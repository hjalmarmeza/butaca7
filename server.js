const { spawn, execSync } = require('child_process');
const crypto = require('crypto');
const express = require('express');
const fs = require('fs');
const http = require('http');
const https = require('https');
const os = require('os');
const path = require('path');
const torrentStream = require('torrent-stream');
const { WebSocketServer } = require('ws');

// Load .env if present (without overriding existing process.env)
try {
  const envFile = path.join(__dirname, '.env');
  if (fs.existsSync(envFile)) {
    fs.readFileSync(envFile, 'utf8').split(/\r?\n/).forEach((line) => {
      const m = line.match(/^\s*([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*)\s*$/);
      if (m && !process.env[m[1]]) process.env[m[1]] = m[2].replace(/^['"]|['"]$/g, '');
    });
  }
} catch {}

const app = express();
const TLS_CERT_PATH = process.env.TLS_CERT_PATH || '';
const TLS_KEY_PATH = process.env.TLS_KEY_PATH || '';
const useTls = Boolean(TLS_CERT_PATH && TLS_KEY_PATH && fs.existsSync(TLS_CERT_PATH) && fs.existsSync(TLS_KEY_PATH));
const server = useTls
  ? https.createServer({ cert: fs.readFileSync(TLS_CERT_PATH), key: fs.readFileSync(TLS_KEY_PATH) }, app)
  : http.createServer(app);
const wss = new WebSocketServer({ server, path: '/ws' });

const PORT = process.env.PORT || 3000;
const SERVER_BOOT_ID = Date.now().toString(36);
const TORRENT_CACHE_DIR = path.join(os.tmpdir(), 'butaca7-cache');
const CONFIG_FILE = path.join(__dirname, 'config.json');

function loadDebridConfig() {
  let fileCfg = {};
  try {
    if (fs.existsSync(CONFIG_FILE)) {
      fileCfg = JSON.parse(fs.readFileSync(CONFIG_FILE, 'utf8'));
    }
  } catch {}
  return {
    realDebridToken: process.env.REAL_DEBRID_TOKEN || fileCfg.realDebridToken || '',
    torboxKey: process.env.TORBOX_API_KEY || fileCfg.torboxKey || '',
  };
}

let debridConfig = loadDebridConfig();
function hasDebrid() {
  return Boolean(debridConfig.realDebridToken || debridConfig.torboxKey);
}

let FFMPEG_BIN = null;
for (const candidate of ['/opt/homebrew/bin/ffmpeg', '/usr/local/bin/ffmpeg', 'ffmpeg']) {
  try {
    execSync(`${candidate} -version`, { stdio: 'ignore' });
    FFMPEG_BIN = candidate;
    break;
  } catch {}
}

let FFPROBE_BIN = null;
for (const candidate of ['/opt/homebrew/bin/ffprobe', '/usr/local/bin/ffprobe', 'ffprobe']) {
  try {
    execSync(`${candidate} -version`, { stdio: 'ignore' });
    FFPROBE_BIN = candidate;
    break;
  } catch {}
}

let activeEngine = null;
let activeEnginePromise = null;
let activeInfoHash = null;
const hlsSessions = new Map();
const streamTrackersMap = new Map();
const streamDirectUrlMap = new Map();

function sanitizeSessionId(raw) {
  const cleaned = String(raw || '').replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 24);
  return cleaned || 'default';
}

function getHlsDir(sessionId) {
  return path.join(TORRENT_CACHE_DIR, `hls-${sanitizeSessionId(sessionId)}`);
}

function stopHlsSession(sessionId) {
  const key = sanitizeSessionId(sessionId);
  const sess = hlsSessions.get(key);
  if (!sess) return;
  hlsSessions.delete(key);
  if (sess.timer) clearInterval(sess.timer);
  if (sess.fileStream) {
    try { sess.fileStream.destroy(); } catch {}
  }
  if (sess.ff) {
    sess.ff._manuallyStopped = true;
    try { sess.ff.kill('SIGCONT'); } catch {}
    try { sess.ff.kill('SIGKILL'); } catch {}
  }
  cleanTorrentCache(sess.dir);
}

function stopAllHlsSessions() {
  for (const key of [...hlsSessions.keys()]) {
    stopHlsSession(key);
  }
}

function getCometAddonBase() {
  const services = [];
  if (debridConfig.torboxKey) services.push({ service: 'torbox', apiKey: debridConfig.torboxKey });
  if (debridConfig.realDebridToken) services.push({ service: 'realdebrid', apiKey: debridConfig.realDebridToken });
  if (!services.length) return null;
  const settings = {
    debridServices: services,
    cachedOnly: true,
    languages_preferred: ['es', 'lat'],
  };
  const b64 = Buffer.from(JSON.stringify(settings)).toString('base64');
  return `https://comet.elfhosted.com/${b64}`;
}

function cleanTorrentCache(targetDir = TORRENT_CACHE_DIR) {
  try {
    fs.rmSync(targetDir, { recursive: true, force: true });
  } catch {}
}

function stopActiveTorrent(sessionId = null) {
  if (sessionId) {
    stopHlsSession(sessionId);
    return;
  }
  stopAllHlsSessions();
  activeEnginePromise = null;
  if (activeEngine) {
    const engineToStop = activeEngine;
    const oldDir = engineToStop._cacheDir;
    activeEngine = null;
    activeInfoHash = null;
    try {
      engineToStop.destroy(() => {
        if (oldDir) cleanTorrentCache(oldDir);
      });
    } catch {
      if (oldDir) cleanTorrentCache(oldDir);
    }
  }
}

cleanTorrentCache();
setInterval(() => {
  const now = Date.now();
  for (const [key, sess] of hlsSessions.entries()) {
    if (now - sess.lastAccessAt > 150000) {
      stopHlsSession(key);
    }
  }
  if (catalogCache.size > 200) catalogCache.clear();
  if (streamsCache.size > 400) streamsCache.clear();
  if (metaCache.size > 400) metaCache.clear();
  if (streamDirectUrlMap.size > 800) streamDirectUrlMap.clear();
}, 60000);

process.on('uncaughtException', (err) => console.error('[Butaca 7] Uncaught exception:', err.message));
process.on('unhandledRejection', (err) => console.error('[Butaca 7] Unhandled rejection:', err?.message || err));
process.on('SIGINT', () => { stopActiveTorrent(); process.exit(0); });
process.on('SIGTERM', () => { stopActiveTorrent(); process.exit(0); });

// In-memory rooms: roomId -> { tv: WebSocket | null, remotes: Set<WebSocket> }
const rooms = new Map();
const catalogCache = new Map();
const titleEsCache = new Map();
const CATALOG_CACHE_FILE = path.join(__dirname, 'catalog-cache.json');
const KNOWN_ESTRENOS_FILE = path.join(__dirname, 'known-estrenos.json');
const RECENT_CATALOG_FILE = path.join(__dirname, 'recent-catalog.json');
const RECENT_TTL_MS = 7 * 24 * 3600 * 1000;
const recentState = { seeded: false, knownIds: new Set(), recent: {} };

const CATALOG_TTL_MS = 24 * 3600 * 1000;
const CATALOG_STALE_KEEP_MS = 7 * 24 * 3600 * 1000;
const catalogRefreshing = new Set();
const catalogInFlight = new Map();

const initialDiskCatalogIds = new Set();
try {
  if (fs.existsSync(CATALOG_CACHE_FILE)) {
    const saved = JSON.parse(fs.readFileSync(CATALOG_CACHE_FILE, 'utf8'));
    const now = Date.now();
    for (const [k, v] of Object.entries(saved || {})) {
      if (v && Array.isArray(v.payload?.items)) {
        v.payload.items.forEach((it) => { if (it?.id && !it.isLive) initialDiskCatalogIds.add(it.id); });
      }
      if (v && v.payload?.items?.length && (now - v.expiresAt) < CATALOG_STALE_KEEP_MS) {
        catalogCache.set(k, v);
      }
    }
    console.log(`[Butaca 7] Loaded ${catalogCache.size} cached catalog categories from disk`);
  }
} catch {}

try {
  if (fs.existsSync(KNOWN_ESTRENOS_FILE)) {
    const knownEst = JSON.parse(fs.readFileSync(KNOWN_ESTRENOS_FILE, 'utf8'));
    if (Array.isArray(knownEst)) knownEst.forEach((id) => { if (id) initialDiskCatalogIds.add(id); });
  }
} catch {}

function pruneRecentCatalog() {
  const now = Date.now();
  let changed = false;
  for (const [id, entry] of Object.entries(recentState.recent)) {
    if (!entry || !entry.addedAt || (now - entry.addedAt) > RECENT_TTL_MS || !entry.item) {
      delete recentState.recent[id];
      changed = true;
    }
  }
  const entries = Object.entries(recentState.recent);
  if (entries.length > 60) {
    entries.sort((a, b) => (b[1]?.addedAt || 0) - (a[1]?.addedAt || 0));
    recentState.recent = Object.fromEntries(entries.slice(0, 60));
    changed = true;
  }
  return changed;
}

let recentSaveTimer = null;
function persistRecentCatalogSoon() {
  clearTimeout(recentSaveTimer);
  recentSaveTimer = setTimeout(() => {
    try {
      pruneRecentCatalog();
      const knownList = Array.from(recentState.knownIds);
      const trimmedKnown = knownList.length > 15000 ? knownList.slice(knownList.length - 15000) : knownList;
      fs.writeFileSync(RECENT_CATALOG_FILE, JSON.stringify({
        seeded: recentState.seeded,
        knownIds: trimmedKnown,
        recent: recentState.recent,
      }));
    } catch {}
  }, 1200);
}

try {
  if (fs.existsSync(RECENT_CATALOG_FILE)) {
    const savedRecent = JSON.parse(fs.readFileSync(RECENT_CATALOG_FILE, 'utf8'));
    recentState.seeded = Boolean(savedRecent?.seeded);
    if (Array.isArray(savedRecent?.knownIds)) {
      savedRecent.knownIds.forEach((id) => { if (id) recentState.knownIds.add(id); });
    }
    if (savedRecent?.recent && typeof savedRecent.recent === 'object') {
      recentState.recent = savedRecent.recent;
    }
    if (pruneRecentCatalog()) persistRecentCatalogSoon();
  }
} catch {}

if (!recentState.seeded && initialDiskCatalogIds.size > 0) {
  initialDiskCatalogIds.forEach((id) => recentState.knownIds.add(id));
  recentState.seeded = true;
  persistRecentCatalogSoon();
}

const BLOCKED_IMDB_IDS = new Set(['tt34491649']); // Mis-indexed wrong movie in Torrentio

function recordRecentCatalogItems(items) {
  if (!Array.isArray(items) || items.length === 0) return;
  const now = Date.now();
  let changed = pruneRecentCatalog();
  for (const item of items) {
    if (!item || !item.id || item.isLive || BLOCKED_IMDB_IDS.has(item.id)) continue;
    if (recentState.knownIds.has(item.id)) continue;
    recentState.knownIds.add(item.id);
    if (recentState.seeded) {
      recentState.recent[item.id] = {
        addedAt: now,
        notified: false,
        item: { ...item, addedAt: now },
      };
    }
    changed = true;
  }
  if (changed) persistRecentCatalogSoon();
}

let catalogSaveTimer = null;
function persistCatalogCacheSoon() {
  clearTimeout(catalogSaveTimer);
  catalogSaveTimer = setTimeout(() => {
    try {
      const obj = {};
      const now = Date.now();
      for (const [k, v] of catalogCache.entries()) {
        if (v && v.payload?.items?.length && (now - v.expiresAt) < CATALOG_STALE_KEEP_MS) obj[k] = v;
      }
      fs.writeFileSync(CATALOG_CACHE_FILE, JSON.stringify(obj));
    } catch {}
  }, 1500);
}

// Curated, 100% verified IMDb IDs + Spanish titles for specialized categories
const CURATED_CHRISTIAN = [
  { id: 'tt0075520', type: 'series', titleEs: 'Jesús de Nazaret (1977)' },
  { id: 'tt0049833', type: 'movie', titleEs: 'Los Diez Mandamientos (1956)' },
  { id: 'tt0079368', type: 'movie', titleEs: 'Jesús (La vida pública de Jesús)' },
  { id: 'tt0335345', type: 'movie', titleEs: 'La Pasión de Cristo' },
  { id: 'tt9471404', type: 'series', titleEs: 'El Elegido (The Chosen)' },
  { id: 'tt0052618', type: 'movie', titleEs: 'Ben-Hur (1959)' },
  { id: 'tt0059245', type: 'movie', titleEs: 'La historia más grande jamás contada' },
  { id: 'tt3832914', type: 'movie', titleEs: 'Cuarto de Guerra' },
  { id: 'tt2528814', type: 'movie', titleEs: 'Dios no está muerto' },
  { id: 'tt4824308', type: 'movie', titleEs: 'Dios no está muerto 2' },
  { id: 'tt1129423', type: 'movie', titleEs: 'A prueba de fuego' },
  { id: 'tt1630036', type: 'movie', titleEs: 'Reto de valientes' },
  { id: 'tt3231054', type: 'movie', titleEs: 'Resucitado (Risen)' },
  { id: 'tt6113488', type: 'movie', titleEs: 'El caso de Cristo' },
  { id: 'tt7083526', type: 'movie', titleEs: 'Un amor inquebrantable' },
  { id: 'tt10098448', type: 'movie', titleEs: 'Jesús Revolución' },
  { id: 'tt7388562', type: 'movie', titleEs: 'Pablo, apóstol de Cristo' },
  { id: 'tt6450186', type: 'movie', titleEs: 'Si solo pudiera imaginar' },
  { id: 'tt1929263', type: 'movie', titleEs: 'El cielo es real' },
  { id: 'tt4257926', type: 'movie', titleEs: 'Milagros del cielo' },
  { id: 'tt0120794', type: 'movie', titleEs: 'El príncipe de Egipto' },
  { id: 'tt0805526', type: 'movie', titleEs: 'Enfrentando a los gigantes' },
  { id: 'tt2872518', type: 'movie', titleEs: 'La cabaña' },
  { id: 'tt9779516', type: 'movie', titleEs: 'Mientras estés conmigo (I Still Believe)' },
  { id: 'tt8186318', type: 'movie', titleEs: 'Vencedor (Overcomer)' },
  { id: 'tt0762121', type: 'movie', titleEs: 'El nacimiento (The Nativity Story)' },
  { id: 'tt3210686', type: 'movie', titleEs: 'Hijo de Dios' },
  { id: 'tt1959490', type: 'movie', titleEs: 'Noé' },
  { id: 'tt1528100', type: 'movie', titleEs: 'Éxodo: Dioses y Reyes' },
  { id: 'tt0043949', type: 'movie', titleEs: 'Quo Vadis (1951)' },
  { id: 'tt0055047', type: 'movie', titleEs: 'Rey de Reyes (1961)' },
  { id: 'tt0046247', type: 'movie', titleEs: 'El manto sagrado (1953)' },
  { id: 'tt0377992', type: 'movie', titleEs: 'El Evangelio según San Juan' },
  { id: 'tt4183692', type: 'movie', titleEs: 'Woodlawn' },
  { id: 'tt4337690', type: 'movie', titleEs: '90 minutos en el cielo' },
  { id: 'tt4056738', type: 'movie', titleEs: '¿Crees? (Do You Believe?)' },
  { id: 'tt1596346', type: 'movie', titleEs: 'Desafío sobre olas (Soul Surfer)' },
];

const CURATED_NOVELAS = [
  { id: 'tt0233127', type: 'series', titleEs: 'Yo soy Betty, la fea (Colombia, 1999)' },
  { id: 'tt0130410', type: 'series', titleEs: 'Marimar (México, 1994)' },
  { id: 'tt0414766', type: 'series', titleEs: 'Rebelde (México, 2004)' },
  { id: 'tt1704637', type: 'series', titleEs: 'La Reina del Sur (2011)' },
  { id: 'tt0216459', type: 'series', titleEs: 'Café con aroma de mujer (Colombia, 1993)' },
  { id: 'tt1244387', type: 'series', titleEs: 'Sin senos no hay paraíso (2008)' },
  { id: 'tt6340304', type: 'series', titleEs: 'Rosario Tijeras (2016)' },
  { id: 'tt8387348', type: 'series', titleEs: 'La Casa de las Flores (México, 2018)' },
  { id: 'tt2187850', type: 'series', titleEs: 'Pablo Escobar: El Patrón del Mal (2012)' },
  { id: 'tt14417802', type: 'series', titleEs: 'El Cartel de los Sapos: El Origen (2021)' },
];

const CURATED_RETRO_MOVIES = [
  { id: 'tt0068646', titleEs: 'El Padrino (1972)' },
  { id: 'tt0071562', titleEs: 'El Padrino II (1974)' },
  { id: 'tt0088763', titleEs: 'Volver al futuro (1985)' },
  { id: 'tt0103064', titleEs: 'Terminator 2 (1991)' },
  { id: 'tt0107290', titleEs: 'Parque Jurásico (1993)' },
  { id: 'tt0133093', titleEs: 'Matrix (1999)' },
  { id: 'tt0110912', titleEs: 'Tiempos violentos (1994)' },
  { id: 'tt0109830', titleEs: 'Forrest Gump (1994)' },
  { id: 'tt0120338', titleEs: 'Titanic (1997)' },
  { id: 'tt0076759', titleEs: 'La guerra de las galaxias (1977)' },
  { id: 'tt0080684', titleEs: 'El imperio contraataca (1980)' },
  { id: 'tt0082971', titleEs: 'Indiana Jones: Los cazadores del arca perdida (1981)' },
  { id: 'tt0095016', titleEs: 'Duro de matar (1988)' },
  { id: 'tt0075148', titleEs: 'Rocky (1976)' },
  { id: 'tt0086250', titleEs: 'Caracortada / Scarface (1983)' },
  { id: 'tt0111161', titleEs: 'Sueños de fuga (1994)' },
  { id: 'tt0114369', titleEs: 'Pecados capitales / Seven (1995)' },
  { id: 'tt0102926', titleEs: 'El silencio de los inocentes (1991)' },
  { id: 'tt0090605', titleEs: 'Aliens: El regreso (1986)' },
  { id: 'tt0083866', titleEs: 'E.T. el extraterrestre (1982)' },
];

const CURATED_RETRO_SERIES = [
  { id: 'tt0108778', titleEs: 'Friends (1994)' },
  { id: 'tt0098904', titleEs: 'Seinfeld (1989)' },
  { id: 'tt0106179', titleEs: 'Los expedientes secretos X (1993)' },
  { id: 'tt0096697', titleEs: 'Los Simpson (1989)' },
  { id: 'tt0098800', titleEs: 'El príncipe del rap (1990)' },
  { id: 'tt0141842', titleEs: 'Los Soprano (1999)' },
  { id: 'tt0098936', titleEs: 'Twin Peaks (1990)' },
  { id: 'tt0118276', titleEs: 'Buffy, la cazavampiros (1997)' },
  { id: 'tt0084967', titleEs: 'Los magníficos / Brigada A (1983)' },
  { id: 'tt0090390', titleEs: 'ALF (1986)' },
  { id: 'tt0092400', titleEs: 'Matrimonio con hijos (1987)' },
  { id: 'tt0086759', titleEs: 'Miami Vice (1984)' },
  { id: 'tt0103359', titleEs: 'Batman: La serie animada (1992)' },
  { id: 'tt0096542', titleEs: 'Guardianes de la bahía (1989)' },
  { id: 'tt0108757', titleEs: 'Sala de emergencias ER (1994)' },
  { id: 'tt0158552', titleEs: 'Hechiceras / Charmed (1998)' },
  { id: 'tt0071007', titleEs: 'La Familia Ingalls (1974)' },
  { id: 'tt0086730', titleEs: 'Camino al Cielo (1984)' },
];

const CURATED_ANIME = [
  { id: 'tt0214341', titleEs: 'Dragon Ball Z' },
  { id: 'tt0409591', titleEs: 'Naruto' },
  { id: 'tt0988824', titleEs: 'Naruto Shippuden' },
  { id: 'tt0388629', titleEs: 'One Piece' },
  { id: 'tt2560140', titleEs: 'Attack on Titan (Shingeki no Kyojin)' },
  { id: 'tt0877057', titleEs: 'Death Note' },
  { id: 'tt9335498', titleEs: 'Demon Slayer (Kimetsu no Yaiba)' },
  { id: 'tt12343534', titleEs: 'Jujutsu Kaisen' },
  { id: 'tt1355642', titleEs: 'Fullmetal Alchemist: Brotherhood' },
  { id: 'tt2098220', titleEs: 'Hunter x Hunter' },
  { id: 'tt0434665', titleEs: 'Bleach' },
  { id: 'tt0213338', titleEs: 'Cowboy Bebop' },
  { id: 'tt0112159', titleEs: 'Neon Genesis Evangelion' },
  { id: 'tt0161952', titleEs: 'Los Caballeros del Zodiaco' },
  { id: 'tt21209876', titleEs: 'Solo Leveling' },
  { id: 'tt4508902', titleEs: 'One-Punch Man' },
  { id: 'tt5626028', titleEs: 'My Hero Academia' },
  { id: 'tt13706018', titleEs: 'Spy x Family' },
  { id: 'tt0088595', titleEs: 'Robotech (1985)' },
  { id: 'tt0088631', titleEs: 'ThunderCats (1985)' },
  { id: 'tt0126158', titleEs: 'He-Man y los Amos del Universo (1983)' },
  { id: 'tt0053502', titleEs: 'Los Picapiedra (1960)' },
  { id: 'tt0103359', titleEs: 'Batman: La serie animada (1992)' },
];

const CURATED_SPORTS = [
  { id: 'tt0075148', type: 'movie', titleEs: 'Rocky (1976)' },
  { id: 'tt3076658', type: 'movie', titleEs: 'Creed: Corazón de campeón (2015)' },
  { id: 'tt1979320', type: 'movie', titleEs: 'Rush: Pasión y gloria (2013)' },
  { id: 'tt1950186', type: 'movie', titleEs: 'Contra lo imposible / Ford v Ferrari (2019)' },
  { id: 'tt1210166', type: 'movie', titleEs: 'El juego de la fortuna / Moneyball (2011)' },
  { id: 'tt0878804', type: 'movie', titleEs: 'Un sueño posible (2009)' },
  { id: 'tt0497465', type: 'movie', titleEs: 'Gol! (2005)' },
  { id: 'tt0087538', type: 'movie', titleEs: 'Karate Kid (1984)' },
  { id: 'tt1424432', type: 'movie', titleEs: 'Senna (2010)' },
  { id: 'tt0995868', type: 'movie', titleEs: 'Pelé: El nacimiento de una leyenda (2016)' },
  { id: 'tt0405159', type: 'movie', titleEs: 'Golpes del destino / Million Dollar Baby (2004)' },
  { id: 'tt1291584', type: 'movie', titleEs: 'La última pelea / Warrior (2011)' },
  { id: 'tt0352248', type: 'movie', titleEs: 'El luchador / Cinderella Man (2005)' },
  { id: 'tt0116695', type: 'movie', titleEs: 'Jerry Maguire (1996)' },
  { id: 'tt0081398', type: 'movie', titleEs: 'Toro salvaje (1980)' },
  { id: 'tt0117705', type: 'movie', titleEs: 'Space Jam (1996)' },
  { id: 'tt6333060', type: 'movie', titleEs: 'Ícaro (2017)' },
  { id: 'tt7775622', type: 'movie', titleEs: 'Free Solo (2018)' },
  { id: 'tt8420184', type: 'series', titleEs: 'El último baile / The Last Dance (2020)' },
  { id: 'tt8289930', type: 'series', titleEs: 'Fórmula 1: Drive to Survive (2019)' },
];

const CURATED_DOCUMENTARIES = [
  { id: 'tt5491994', type: 'series', titleEs: 'Planeta Tierra II (2016)' },
  { id: 'tt9253866', type: 'series', titleEs: 'Nuestro Planeta (2019)' },
  { id: 'tt0795176', type: 'series', titleEs: 'Planeta Tierra (2006)' },
  { id: 'tt2395695', type: 'series', titleEs: 'Cosmos: Una odisea del espacio-tiempo (2014)' },
  { id: 'tt12888462', type: 'movie', titleEs: 'Mi maestro el pulpo (2020)' },
  { id: 'tt11564570', type: 'movie', titleEs: 'El dilema de las redes sociales (2020)' },
  { id: 'tt1645089', type: 'movie', titleEs: 'Trabajo confidencial / Inside Job (2010)' },
  { id: 'tt4044364', type: 'movie', titleEs: 'Citizenfour (2014)' },
];

for (const list of [CURATED_CHRISTIAN, CURATED_NOVELAS, CURATED_RETRO_MOVIES, CURATED_RETRO_SERIES, CURATED_ANIME, CURATED_SPORTS, CURATED_DOCUMENTARIES]) {
  for (const item of list) titleEsCache.set(item.id, item.titleEs);
}

const ACCESS_PIN = String(process.env.ACCESS_PIN || '').trim();
const AUTH_COOKIE_NAME = 'b7_auth';
const AUTH_COOKIE_TTL_SEC = 365 * 24 * 3600;
const authAttempts = new Map();

function getAuthSecret() {
  return process.env.AUTH_SECRET || crypto
    .createHash('sha256')
    .update(`${ACCESS_PIN}|${debridConfig.torboxKey}|${debridConfig.realDebridToken}|butaca7-family`)
    .digest('hex');
}

function sha256Buf(val) {
  return crypto.createHash('sha256').update(String(val || '')).digest();
}

function parseCookies(req) {
  const out = {};
  const raw = req?.headers?.cookie;
  if (!raw || typeof raw !== 'string') return out;
  raw.split(';').forEach((part) => {
    const idx = part.indexOf('=');
    if (idx <= 0) return;
    const k = part.slice(0, idx).trim();
    const v = part.slice(idx + 1).trim();
    try { out[k] = decodeURIComponent(v); } catch { out[k] = v; }
  });
  return out;
}

function createAuthToken() {
  const issuedAt = String(Date.now());
  const sig = crypto.createHmac('sha256', getAuthSecret()).update(issuedAt).digest('hex');
  return `${issuedAt}.${sig}`;
}

function verifyAuthToken(token) {
  if (!ACCESS_PIN) return true;
  if (!token || typeof token !== 'string') return false;
  const dot = token.indexOf('.');
  if (dot <= 0) return false;
  const issuedAt = token.slice(0, dot);
  const sig = token.slice(dot + 1);
  if (!/^\d+$/.test(issuedAt) || !/^[0-9a-f]{64}$/i.test(sig)) return false;
  const ts = Number(issuedAt);
  const now = Date.now();
  if (!Number.isFinite(ts) || ts > now + 300000 || (now - ts) > AUTH_COOKIE_TTL_SEC * 1000) return false;
  const expected = crypto.createHmac('sha256', getAuthSecret()).update(issuedAt).digest('hex');
  try {
    return crypto.timingSafeEqual(Buffer.from(sig, 'hex'), Buffer.from(expected, 'hex'));
  } catch {
    return false;
  }
}

function isRequestAuthenticated(req) {
  if (!ACCESS_PIN) return true;
  const cookies = parseCookies(req);
  return verifyAuthToken(cookies[AUTH_COOKIE_NAME]);
}

app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

app.get('/', (_req, res) => res.sendFile(path.join(__dirname, 'public', 'tv.html')));
app.get('/favicon.ico', (_req, res) => res.status(204).end());
app.get('/tv', (_req, res) => res.sendFile(path.join(__dirname, 'public', 'tv.html')));
app.get('/remote', (_req, res) => res.sendFile(path.join(__dirname, 'public', 'remote.html')));

app.get('/api/auth/status', (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  res.json({
    required: Boolean(ACCESS_PIN),
    authenticated: isRequestAuthenticated(req),
  });
});

function setAuthCookie(res, token) {
  const parts = [
    `${AUTH_COOKIE_NAME}=${encodeURIComponent(token)}`,
    'Path=/',
    `Max-Age=${AUTH_COOKIE_TTL_SEC}`,
    'HttpOnly',
    'SameSite=Lax',
  ];
  if (useTls) parts.push('Secure');
  res.setHeader('Set-Cookie', parts.join('; '));
}

app.post('/api/auth/unlock', (req, res) => {
  if (!ACCESS_PIN) {
    return res.json({ ok: true });
  }
  const ip = req.socket?.remoteAddress || 'unknown';
  const now = Date.now();
  let rec = authAttempts.get(ip);
  if (rec && now - rec.windowStart > 15 * 60 * 1000) {
    rec = null;
    authAttempts.delete(ip);
  }
  if (rec && rec.count >= 8) {
    return res.status(429).json({ ok: false, error: 'Demasiados intentos. Espera 15 minutos.' });
  }

  const savedToken = typeof req.body?.token === 'string' ? req.body.token.trim() : '';
  if (savedToken) {
    if (verifyAuthToken(savedToken)) {
      authAttempts.delete(ip);
      setAuthCookie(res, savedToken);
      return res.json({ ok: true, token: savedToken });
    }
    return res.status(401).json({ ok: false, error: 'Sesión expirada.' });
  }

  const submitted = String(req.body?.pin || '').trim();
  const valid = submitted.length > 0 && crypto.timingSafeEqual(sha256Buf(submitted), sha256Buf(ACCESS_PIN));
  if (!valid) {
    if (!rec) rec = { count: 0, windowStart: now };
    rec.count += 1;
    authAttempts.set(ip, rec);
    return res.status(401).json({ ok: false, error: 'PIN incorrecto.' });
  }

  authAttempts.delete(ip);
  const token = createAuthToken();
  setAuthCookie(res, token);
  return res.json({ ok: true, token });
});

app.post('/api/auth/logout', (_req, res) => {
  const parts = [
    `${AUTH_COOKIE_NAME}=`,
    'Path=/',
    'Max-Age=0',
    'HttpOnly',
    'SameSite=Lax',
  ];
  if (useTls) parts.push('Secure');
  res.setHeader('Set-Cookie', parts.join('; '));
  res.json({ ok: true });
});

app.use('/api', (req, res, next) => {
  if (req.path === '/server-info' || req.path.startsWith('/auth/')) {
    return next();
  }
  if (!isRequestAuthenticated(req)) {
    return res.status(401).json({ error: 'PIN requerido' });
  }
  return next();
});

function getLocalIp() {
  const nets = os.networkInterfaces();
  for (const name of Object.keys(nets)) {
    for (const net of nets[name]) {
      if (net.family === 'IPv4' && !net.internal) {
        return net.address;
      }
    }
  }
  return 'localhost';
}

const TIZEN_CERT_EXPIRES = process.env.TIZEN_CERT_EXPIRES || '2027-12-13T20:27:38Z';

app.get('/api/server-info', (_req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  const certMs = Date.parse(TIZEN_CERT_EXPIRES);
  const certDaysLeft = Number.isFinite(certMs) ? Math.ceil((certMs - Date.now()) / 86400000) : null;
  res.json({
    bootId: SERVER_BOOT_ID,
    localUrl: `http://${getLocalIp()}:${PORT}`,
    hasRealDebrid: Boolean(debridConfig.realDebridToken),
    hasTorbox: Boolean(debridConfig.torboxKey),
    certExpiresAt: TIZEN_CERT_EXPIRES,
    certDaysLeft,
  });
});

app.post('/api/debrid-config', (req, res) => {
  if (process.env.ALLOW_DEBRID_CONFIG_API !== 'true') {
    return res.status(403).json({ error: 'Configuración de Debrid deshabilitada por seguridad.' });
  }
  const rd = typeof req.body?.realDebridToken === 'string' ? req.body.realDebridToken.trim() : debridConfig.realDebridToken;
  const tb = typeof req.body?.torboxKey === 'string' ? req.body.torboxKey.trim() : debridConfig.torboxKey;
  debridConfig = { realDebridToken: rd, torboxKey: tb };
  try {
    fs.writeFileSync(CONFIG_FILE, JSON.stringify(debridConfig, null, 2));
  } catch {}
  catalogCache.clear();
  streamsCache.clear();
  res.json({
    ok: true,
    hasRealDebrid: Boolean(debridConfig.realDebridToken),
    hasTorbox: Boolean(debridConfig.torboxKey),
  });
});

function mapCinemetaItem(m, categoryLabel, forcedTitleEs = '') {
  return {
    id: m.id,
    type: m.type || 'movie',
    title: m.name || forcedTitleEs,
    titleEs: forcedTitleEs || titleEsCache.get(m.id) || m.name,
    year: m.releaseInfo || '',
    duration: m.runtime || '',
    category: categoryLabel || (m.genres && m.genres[0]) || 'Tendencias',
    genre: (m.genres || []).join(' • ') || 'Película',
    rating: m.imdbRating || '7.5',
    cast: m.cast || [],
    overview: m.description || 'Sin descripción disponible.',
    poster: m.poster || `https://images.metahub.space/poster/medium/${m.id}/img`,
    backdrop: m.background || `https://images.metahub.space/background/medium/${m.id}/img`,
  };
}

function capitalizeTitleEs(str, orig) {
  const s = (str || '').trim();
  if (!s) return orig || '';
  return s.charAt(0).toUpperCase() + s.slice(1);
}

async function translateChunkToSpanish(texts) {
  if (!texts.length) return { ok: true, lines: [] };
  try {
    const r = await fetch(
      'https://translate.googleapis.com/translate_a/single?client=gtx&sl=auto&tl=es&dt=t',
      {
        method: 'POST',
        headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
        body: 'q=' + encodeURIComponent(texts.join('\n')),
      }
    );
    if (!r.ok) return { ok: false, lines: texts };
    const data = await r.json();
    const joined = (data[0] || []).map((chunk) => chunk[0]).join('');
    const lines = joined.split('\n');
    if (lines.length === texts.length) {
      return { ok: true, lines: lines.map((s, idx) => capitalizeTitleEs(s, texts[idx])) };
    }
    return { ok: false, lines: texts };
  } catch {
    return { ok: false, lines: texts };
  }
}

async function translateBatchToSpanish(texts) {
  if (!texts.length) return { ok: false, lines: [] };
  const CHUNK_SIZE = 20;
  const results = [];
  for (let i = 0; i < texts.length; i += CHUNK_SIZE) {
    const chunk = texts.slice(i, i + CHUNK_SIZE);
    let res = await translateChunkToSpanish(chunk);
    if (!res.ok && chunk.length > 3) {
      const subRes = [];
      for (let j = 0; j < chunk.length; j += 5) {
        subRes.push(await translateChunkToSpanish(chunk.slice(j, j + 5)));
      }
      if (subRes.every((x) => x.ok)) {
        res = { ok: true, lines: subRes.flatMap((x) => x.lines) };
      }
    }
    results.push(res);
    if (i + CHUNK_SIZE < texts.length) await new Promise((r) => setTimeout(r, 90));
  }
  return {
    ok: results.some((r) => r.ok),
    lines: results.flatMap((r) => r.lines),
    chunkOkFlags: results.flatMap((r) => r.lines.map(() => r.ok)),
  };
}

async function fetchWikidataSpanishTitles(imdbIds) {
  const cleanIds = [...new Set((imdbIds || []).filter((id) => /^tt\d+$/.test(id)))].slice(0, 60);
  if (!cleanIds.length) return {};
  try {
    const vals = cleanIds.map((id) => `"${id}"`).join(' ');
    const sparql = `SELECT ?imdb ?labelEs WHERE { VALUES ?imdb { ${vals} } ?item wdt:P345 ?imdb . ?item rdfs:label ?labelEs FILTER(LANG(?labelEs) = "es") }`;
    const r = await fetch(`https://query.wikidata.org/sparql?format=json&query=${encodeURIComponent(sparql)}`, {
      headers: { 'User-Agent': 'Butaca7App/1.0 (https://butaca7.onrender.com)' },
      signal: AbortSignal.timeout(3500),
    });
    if (!r.ok) return {};
    const d = await r.json();
    const out = {};
    for (const row of (d.results?.bindings || [])) {
      const imdb = row.imdb?.value;
      const es = row.labelEs?.value;
      if (imdb && es && !out[imdb]) out[imdb] = es;
    }
    return out;
  } catch {
    return {};
  }
}

async function enrichWithSpanishTitles(items) {
  items.forEach((item) => {
    if (titleEsCache.has(item.id)) item.titleEs = titleEsCache.get(item.id);
  });
  let missing = items.filter((item) => !titleEsCache.has(item.id) && item.titleEs === item.title && item.title);
  if (missing.length > 0) {
    const wikiMap = await fetchWikidataSpanishTitles(missing.map((m) => m.id));
    missing.forEach((m) => {
      const wEs = wikiMap[m.id];
      if (wEs && wEs.toLowerCase() !== m.title.toLowerCase()) {
        titleEsCache.set(m.id, wEs);
        m.titleEs = wEs;
      }
    });
    missing = missing.filter((item) => !titleEsCache.has(item.id) && item.titleEs === item.title);
  }
  if (missing.length > 0) {
    const res = await translateBatchToSpanish(missing.map((m) => m.title));
    missing.forEach((m, idx) => {
      if (res.chunkOkFlags && res.chunkOkFlags[idx]) {
        const es = res.lines[idx] || m.title;
        titleEsCache.set(m.id, es);
        m.titleEs = es;
      }
    });
  }
  const topOverviews = items.slice(0, 6).filter((m) => m.overview && m.overview !== 'Sin descripción disponible.' && !m._ovTranslated);
  if (topOverviews.length > 0) {
    const ovRes = await translateBatchToSpanish(topOverviews.map((m) => m.overview.replace(/\s+/g, ' ').trim()));
    topOverviews.forEach((m, idx) => {
      if (ovRes.chunkOkFlags && ovRes.chunkOkFlags[idx] && ovRes.lines[idx]) {
        m.overview = ovRes.lines[idx];
        m._ovTranslated = true;
      }
    });
  }
  return items;
}

async function fetchCuratedMetas(defaultType, curatedList, categoryLabel) {
  const results = await Promise.all(
    curatedList.map(async (entry) => {
      const itemType = entry.type || defaultType;
      try {
        const r = await fetch(`https://v3-cinemeta.strem.io/meta/${itemType}/${entry.id}.json`);
        if (!r.ok) return null;
        const data = await r.json();
        if (!data.meta) return null;
        titleEsCache.set(entry.id, entry.titleEs);
        return mapCinemetaItem({ ...data.meta, type: itemType }, categoryLabel, entry.titleEs);
      } catch {
        return null;
      }
    })
  );
  return results.filter(Boolean);
}

async function resolveStreamsForId(type, id, fastMode = false) {
  const mediaType = type === 'series' ? 'series' : 'movie';
  const streamId = mediaType === 'series' && !id.includes(':') ? `${id}:1:1` : id;
  const cacheKey = `${mediaType}|${streamId}`;
  if (streamsCache.has(cacheKey)) {
    return streamsCache.get(cacheKey).streams;
  }

  const [cleanImdb, reqSeason, reqEpisode] = id.split(':');
  const cometBase = getCometAddonBase();
  const addons = [
    ...(cometBase ? [`${cometBase}/stream/${mediaType}/${streamId}.json`] : []),
    `https://peerflix.mov/stream/${mediaType}/${streamId}.json`,
    `https://torrentio.strem.fun/stream/${mediaType}/${streamId}.json`,
  ];

  const collected = [];
  await Promise.all([
    ...addons.map(async (addonUrl) => {
      try {
        const controller = new AbortController();
        const timer = setTimeout(() => controller.abort(), fastMode ? 5500 : 8500);
        const r = await fetch(addonUrl, {
          headers: { 'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)' },
          signal: controller.signal,
        });
        clearTimeout(timer);
        if (!r.ok) return;
        const data = await r.json();
        if (Array.isArray(data.streams)) {
          collected.push(...data.streams);
        }
      } catch {}
    }),
    (async () => {
      if (mediaType !== 'series') return;
      const numId = cleanImdb.replace(/^tt/, '');
      try {
        const controller = new AbortController();
        const timer = setTimeout(() => controller.abort(), fastMode ? 3500 : 6000);
        const r = await fetch(`https://eztvx.to/api/get-torrents?imdb_id=${encodeURIComponent(numId)}&limit=100`, {
          headers: { 'User-Agent': 'Mozilla/5.0' },
          signal: controller.signal,
        });
        clearTimeout(timer);
        if (!r.ok) return;
        const d = await r.json();
        const sTarget = reqSeason || '1';
        const eTarget = reqEpisode || '1';
        const epTag = new RegExp(`S0?${sTarget}E0?${eTarget}\\b`, 'i');
        (d.torrents || []).forEach((t) => {
          if (t.hash && epTag.test(t.filename || '')) {
            collected.push({
              name: 'EZTV',
              description: `${t.filename} 👤 ${t.seeds || 0}`,
              infoHash: t.hash,
            });
          }
        });
      } catch {}
    })(),
  ]);

  const ADULT_SPAM_RE = /\b(xxx|porn\w*|brazzers|bangbros|naughtyamerica|realitykings|evilangel|blacked|tushy|vixen|deeper|hentai|onlyfans|milf|fuck\w*|pussy|cock|dick|blowjob|cumshot|threesome|orgy|gangbang|xvideos|pornhub|xnxx|redtube|nsfw|lolita|shemale|sexmex|legalporno)\b|private\s*-\s*/i;

  const seen = new Set();
  const mappedStreams = collected
    .map((s) => {
      const bingeHash = s.behaviorHints?.bingeGroup?.split('|')[2];
      const infoHash = (s.infoHash || bingeHash || '').toLowerCase();
      return { s, infoHash };
    })
    .filter(({ infoHash }) => infoHash && !seen.has(infoHash) && seen.add(infoHash))
    .filter(({ s }) => {
      const raw = `${s.name || ''} ${s.description || ''} ${s.title || ''} ${s.behaviorHints?.filename || ''}`;
      if (ADULT_SPAM_RE.test(raw)) return false;
      if (mediaType === 'movie' && Number.isInteger(s.fileIdx) && s.fileIdx > 25) return false;
      return true;
    })
    .map(({ s, infoHash }) => {
      const { desc, filename, isSpanish } = analyzeStreamSpanish(s);
      const seeds = parseSeeds(desc);
      const isCached = Boolean(s.url && /⚡|comet/i.test(`${s.name || ''} ${s.behaviorHints?.bingeGroup || ''}`));
      const label = `${(s.name || 'Stream').replace(/\n+/g, ' ')} • ${(filename || desc).slice(0, 65)}`;

      if (s.url) {
        streamDirectUrlMap.set(infoHash, { url: s.url, filename: filename || 'video.mkv' });
      }
      if (Array.isArray(s.sources)) {
        const trackers = s.sources
          .filter((t) => typeof t === 'string' && t.startsWith('tracker:'))
          .map((t) => t.replace('tracker:', ''));
        if (trackers.length) streamTrackersMap.set(infoHash, trackers);
      }

      return {
        rawStream: s,
        infoHash,
        fileIdx: s.fileIdx ?? null,
        label,
        seeds,
        isCached,
        isSpanish,
        isMp4: /\.mp4|\.m4v|\.webm/i.test(`${desc} ${filename}`),
        score: scoreStream(s, isCached),
      };
    });

  if (debridConfig.torboxKey && mappedStreams.length > 0) {
    const unchecked = mappedStreams.filter((x) => !x.isCached).map((x) => x.infoHash);
    if (unchecked.length > 0) {
      const tbCached = await checkTorboxCachedBatch(unchecked);
      mappedStreams.forEach((x) => {
        if (!x.isCached && tbCached.has(x.infoHash)) {
          x.isCached = true;
          x.label = `[TB⚡] ${x.label}`;
          x.score = scoreStream(x.rawStream, true);
        }
      });
    }
  }

  const cachedOnly = debridConfig.torboxKey ? mappedStreams.filter((x) => x.isCached) : [];
  const pool = cachedOnly.length > 0 ? cachedOnly : mappedStreams;

  const torrentStreams = pool
    .map(({ rawStream: _omit, ...rest }) => rest)
    .filter((s) => s.score > -700)
    .sort((a, b) => (b.isSpanish ? 1 : 0) - (a.isSpanish ? 1 : 0) || b.score - a.score)
    .slice(0, 8);

  if (torrentStreams.length > 0) {
    streamsCache.set(cacheKey, { streams: torrentStreams });
  }
  return torrentStreams;
}

async function checkTorboxCachedBatch(hashes) {
  const key = debridConfig.torboxKey;
  const cachedSet = new Set();
  if (!key || !hashes.length) return cachedSet;

  const unique = [...new Set(hashes.map((h) => h.toLowerCase()))];
  for (let i = 0; i < unique.length; i += 80) {
    const chunk = unique.slice(i, i + 80);
    try {
      const r = await fetch('https://api.torbox.app/v1/api/torrents/checkcached?format=list&list_files=false', {
        method: 'POST',
        headers: { Authorization: `Bearer ${key}`, 'Content-Type': 'application/json' },
        body: JSON.stringify({ hashes: chunk }),
      });
      if (!r.ok) continue;
      const d = await r.json();
      if (Array.isArray(d.data)) {
        d.data.forEach((entry) => {
          if (entry && entry.hash && entry.cached !== false) cachedSet.add(entry.hash.toLowerCase());
        });
      } else if (d.data && typeof d.data === 'object') {
        Object.entries(d.data).forEach(([k, v]) => {
          if (v && v.cached !== false) cachedSet.add((v.hash || k).toLowerCase());
        });
      }
    } catch {}
  }
  return cachedSet;
}

async function mapWithConcurrency(arr, limit, fn) {
  const results = new Array(arr.length);
  let idx = 0;
  await Promise.all(
    Array.from({ length: Math.min(limit, arr.length) }, async () => {
      while (idx < arr.length) {
        const i = idx++;
        results[i] = await fn(arr[i], i);
      }
    })
  );
  return results;
}

async function filterPlayableItems(items) {
  const debridOn = hasDebrid();
  const subset = items.slice(0, 50);
  const withStreams = await mapWithConcurrency(subset, 12, async (item) => {
    const streams = await resolveStreamsForId(item.type || 'movie', item.id, true);
    return { item, streams };
  });

  // When TorBox is active, batch-check non-Comet hashes; Comet streams are already cachedOnly=true!
  let cachedSet = null;
  if (debridConfig.torboxKey) {
    const nonCometHashes = withStreams
      .flatMap((x) => x.streams.filter((s) => !s.isCached).map((s) => s.infoHash));
    cachedSet = nonCometHashes.length > 0 ? await checkTorboxCachedBatch(nonCometHashes) : new Set();
  }

  return withStreams
    .map(({ item, streams }) => {
      let healthy;
      if (cachedSet !== null) {
        healthy = streams
          .filter((s) => s.isCached || cachedSet.has(s.infoHash.toLowerCase()))
          .sort((a, b) => (b.isSpanish ? 1 : 0) - (a.isSpanish ? 1 : 0) || b.score - a.score);
        if (healthy.length > 0) {
          const mediaType = item.type === 'series' ? 'series' : 'movie';
          const streamId = mediaType === 'series' ? `${item.id}:1:1` : item.id;
          streamsCache.set(`${mediaType}|${streamId}`, { streams: healthy });
        }
      } else {
        healthy = debridOn ? streams : streams.filter((s) => s.seeds >= 5);
      }
      if (healthy.length === 0) return null;
      return {
        ...item,
        hasSpanish: healthy.some((s) => s.isSpanish),
        streamCount: healthy.length,
      };
    })
    .filter(Boolean);
}

async function fetchCinemetaPages(targetType, targetGenre, offsets, catalogName = 'top') {
  const pages = await Promise.all(
    offsets.map(async (s) => {
      try {
        const url = targetGenre
          ? `https://v3-cinemeta.strem.io/catalog/${targetType}/${catalogName}/genre=${encodeURIComponent(targetGenre)}&skip=${s}.json`
          : `https://v3-cinemeta.strem.io/catalog/${targetType}/${catalogName}/skip=${s}.json`;
        const r = await fetch(url);
        const d = await r.json();
        return d.metas || [];
      } catch {
        return [];
      }
    })
  );
  const seen = new Set();
  const merged = [];
  for (const metas of pages) {
    for (const m of metas) {
      if (m && m.id && !seen.has(m.id)) {
        seen.add(m.id);
        merged.push(m);
      }
    }
  }
  return merged;
}

const subsAvailCache = new Map();
async function hasSpanishSubtitles(type, id) {
  const key = `${type}|${id}`;
  if (subsAvailCache.has(key)) return subsAvailCache.get(key);
  try {
    const r = await fetch(`https://opensubtitles-v3.strem.io/subtitles/${type === 'series' ? 'series' : 'movie'}/${encodeURIComponent(id)}.json`, {
      signal: AbortSignal.timeout(3500),
    });
    if (!r.ok) { subsAvailCache.set(key, false); return false; }
    const d = await r.json();
    const ok = Array.isArray(d.subtitles) && d.subtitles.some((s) => s.url && /^(spa|es|spl|spn)$/i.test(String(s.lang || '').trim()));
    subsAvailCache.set(key, ok);
    return ok;
  } catch {
    return false;
  }
}

async function filterSpanishAudioItems(items, maxItems = 36) {
  const verified = [];
  const BATCH = 20;
  const FOREIGN_ONLY_RE = /\b(ita|italian|rus|russian|vostfr|french|fra|ger|german|por|portuguese)\b/i;
  for (let i = 0; i < items.length && verified.length < maxItems; i += BATCH) {
    const slice = items.slice(i, i + BATCH);
    const checks = await Promise.all(
      slice.map(async (item) => {
        try {
          const streams = await resolveStreamsForId(item.type, item.id, true);
          if (streams.some((s) => s.isSpanish)) {
            item.hasSpanish = true;
            return item;
          }
          const hasEnglishCandidate = streams.some((s) => !FOREIGN_ONLY_RE.test(s.label || ''));
          if (hasEnglishCandidate && await hasSpanishSubtitles(item.type, item.id)) {
            item.hasSpanish = false;
            item.hasSpanishSub = true;
            return item;
          }
        } catch {}
        return null;
      })
    );
    for (const hit of checks) {
      if (hit && verified.length < maxItems) verified.push(hit);
    }
  }
  return verified;
}

function plutoLiveUrl(channelId) {
  return `https://service-stitcher.clusters.pluto.tv/v1/stitch/embed/hls/channel/${channelId}/master.m3u8?advertisingId=&appName=web&appVersion=unknown&appStoreUrl=&architecture=&buildVersion=&clientTime=0&deviceDNT=0&deviceId=504b81bc-071c-4f3a-b63a-1806b6c48090&deviceMake=Chrome&deviceModel=web&deviceType=web&deviceVersion=unknown&includeExtendedEvents=false&sid=0fc9c814-fab5-11f1-bdc3-1a313ecb50a5&userId=&serverSideAds=false`;
}

app.get('/api/catalog', async (req, res) => {
  const genre = req.query.genre ? String(req.query.genre) : '';
  const type = req.query.type === 'series' ? 'series' : 'movie';
  const custom = req.query.custom ? String(req.query.custom) : '';
  const skip = Number(req.query.skip || 0);
  const forceRefresh = req.query.refresh === '1';
  const cacheKey = `${type}|${genre}|${custom}|${skip}`;

  if (custom === 'recientes') {
    if (skip > 0) return res.json({ source: 'recent', items: [] });
    if (pruneRecentCatalog()) persistRecentCatalogSoon();
    const recentItems = Object.values(recentState.recent)
      .filter((entry) => entry && entry.item && (Date.now() - entry.addedAt) <= RECENT_TTL_MS)
      .sort((a, b) => (b.addedAt || 0) - (a.addedAt || 0))
      .slice(0, 30)
      .map((entry) => ({ ...entry.item, addedAt: entry.addedAt }));
    return res.json({ source: 'recent', items: recentItems });
  }

  const cached = catalogCache.get(cacheKey);
  if (!forceRefresh && cached && cached.payload?.items?.length) {
    if (cached.expiresAt <= Date.now() && !catalogRefreshing.has(cacheKey)) {
      catalogRefreshing.add(cacheKey);
      const selfOrigin = useTls ? `https://butaca7.duckdns.org:${PORT}` : `http://127.0.0.1:${PORT}`;
      const qs = new URLSearchParams({ type, skip: String(skip), refresh: '1' });
      if (genre) qs.set('genre', genre);
      if (custom) qs.set('custom', custom);
      const headers = ACCESS_PIN ? { Cookie: `${AUTH_COOKIE_NAME}=${encodeURIComponent(createAuthToken())}` } : {};
      fetch(`${selfOrigin}/api/catalog?${qs.toString()}`, { headers })
        .catch(() => {})
        .finally(() => catalogRefreshing.delete(cacheKey));
    }
    return res.json(cached.payload);
  }

  if (catalogInFlight.has(cacheKey)) {
    try {
      const payload = await catalogInFlight.get(cacheKey);
      return res.json(payload);
    } catch {
      return res.json(cached?.payload || { source: 'error', items: [] });
    }
  }

  const buildPromise = (async () => {
    let items = [];

    if (custom === 'estrenos') {
      const curYear = new Date().getFullYear();
      const [yCur, yPrev] = await Promise.all([
        fetchCinemetaPages(type, String(curYear), [skip], 'year'),
        fetchCinemetaPages(type, String(curYear - 1), [skip], 'year'),
      ]);
      const seen = new Set();
      const merged = [...yCur, ...yPrev].filter((m) => m && m.id && !seen.has(m.id) && seen.add(m.id));
      items = merged.map((m) => mapCinemetaItem({ ...m, type }, type === 'series' ? 'Series en Estreno' : 'Estrenos'));
      await enrichWithSpanishTitles(items);
    } else if (custom === 'cristianas') {
      if (skip === 0) {
        const liveChristian = [
          {
            id: 'live-bethel-tv',
            title: 'Bethel TV (En Vivo)',
            titleEs: '🔴 Bethel TV • Canal Cristiano (En Vivo)',
            overview: 'Señal cristiana en vivo las 24 horas en español desde Perú.',
            poster: 'https://images.unsplash.com/photo-1507692049790-de58290a4334?w=600&q=80',
            backdrop: 'https://images.unsplash.com/photo-1507692049790-de58290a4334?w=1280&q=80',
            liveUrl: 'https://alfa.betheltv.tv/srt/3_abr/playlist.m3u8',
          },
          {
            id: 'live-enlace-tv',
            title: 'Enlace TV (En Vivo)',
            titleEs: '🔴 Enlace TV • Canal Cristiano (En Vivo)',
            overview: 'Programación cristiana familiar, música y mensajes en español.',
            poster: 'https://images.unsplash.com/photo-1438232992991-995b7058bbb3?w=600&q=80',
            backdrop: 'https://images.unsplash.com/photo-1438232992991-995b7058bbb3?w=1280&q=80',
            liveUrl: 'https://v2.tustreaming.cl/enlacebpbtv/index.m3u8',
          },
          {
            id: 'live-3abn-praise',
            title: '3ABN Praise Him Music (En Vivo)',
            titleEs: '🔴 3ABN Praise Him • Música Cristiana (En Vivo)',
            overview: 'Alabanza y música cristiana instrumental y vocal las 24 horas.',
            poster: 'https://images.unsplash.com/photo-1511671782779-c97d3d27a1d4?w=600&q=80',
            backdrop: 'https://images.unsplash.com/photo-1511671782779-c97d3d27a1d4?w=1280&q=80',
            liveUrl: 'https://3abn.bozztv.com/3abn1/PraiseHim/smil:PraiseHim.smil/playlist.m3u8',
          },
        ].map((ch) => ({
          ...ch,
          type: 'tv',
          year: 'EN VIVO',
          rating: 'LIVE',
          genre: 'Películas Cristianas',
          isLive: true,
        }));
        const christianVod = await fetchCuratedMetas('movie', CURATED_CHRISTIAN, 'Películas Cristianas');
        let superlibroItems = [];
        try {
          const slUrl = `https://archive.org/advancedsearch.php?q=${encodeURIComponent('title:(Superlibro) AND mediatype:movies')}&fl[]=identifier,title,year&rows=41&output=json`;
          const slRes = await fetch(slUrl);
          const slDocs = (await slRes.json())?.response?.docs || [];
          const resolvedSl = await Promise.all(slDocs.map(async (d) => {
            const ident = d?.identifier;
            if (!ident) return null;
            try {
              const fr = await fetch(`https://archive.org/metadata/${encodeURIComponent(ident)}/files`);
              const mp4s = ((await fr.json())?.result || []).filter((f) => String(f.name || '').toLowerCase().endsWith('.mp4'));
              if (!mp4s.length) return null;
              mp4s.sort((a, b) => (Number(b.size) || 0) - (Number(a.size) || 0));
              return {
                id: `arch-${ident}`,
                type: 'movie',
                title: d.title || ident,
                titleEs: `🐣 ${d.title || ident}`,
                year: String(d.year || 'Infantil'),
                rating: 'HD',
                genre: 'Infantil Cristiano',
                overview: 'Episodio infantil cristiano de Superlibro en español.',
                poster: `https://archive.org/services/img/${encodeURIComponent(ident)}`,
                backdrop: `https://archive.org/services/img/${encodeURIComponent(ident)}`,
                mp4Url: `https://archive.org/download/${encodeURIComponent(ident)}/${encodeURIComponent(mp4s[0].name)}`,
                hasSpanish: true,
              };
            } catch {
              return null;
            }
          }));
          const resolvedEps = resolvedSl.filter(Boolean);
          if (resolvedEps.length > 0) {
            superlibroItems = [{
              id: 'arch-superlibro-series',
              type: 'series',
              title: 'Superlibro',
              titleEs: '🐣 Superlibro (Serie Infantil Cristiana)',
              year: 'Serie',
              rating: 'HD',
              genre: 'Infantil Cristiano',
              overview: `Serie infantil cristiana con ${resolvedEps.length} episodios en español.`,
              poster: resolvedEps[0].poster,
              backdrop: resolvedEps[0].backdrop,
              hasSpanish: true,
              archiveEpisodes: resolvedEps.map((ep, idx) => ({
                season: 1,
                episode: idx + 1,
                title: ep.title,
                mp4Url: ep.mp4Url,
              })),
            }];
          }
        } catch {}
        items = [...liveChristian, ...christianVod, ...superlibroItems];
      } else {
        items = [];
      }
    } else if (custom === 'predicas') {
      try {
        const cleanCards = [];
        if (skip === 0) {
          // 1 & 2. En Contacto (Dr. Charles Stanley) split cleanly into Mensajes & Devocionales en Radio
          try {
            const stRes = await fetch('https://archive.org/metadata/en-contacto-stanley-videos-oct-nov-2026/files');
            const stFiles = ((await stRes.json())?.result || [])
              .map((f) => String(f.name || ''))
              .filter((n) => n.toLowerCase().endsWith('.mp4') && !n.toLowerCase().endsWith('.ia.mp4'));
            const cleanEpTitle = (n) => n.replace(/^\d{8}_[A-Za-z0-9_-]+_/, '').replace(/\.mp4$/i, '').replace(/：/g, ':').trim();
            const radioFiles = stFiles.filter((n) => /Hoy En Radio/i.test(n));
            const sermonFiles = stFiles.filter((n) => !/Hoy En Radio/i.test(n));

            if (sermonFiles.length > 0) {
              cleanCards.push({
                id: 'arch-charles-stanley-mensajes',
                type: 'series',
                title: 'En Contacto — Mensajes Bíblicos',
                titleEs: 'En Contacto • Mensajes (Dr. Charles Stanley)',
                year: 'Serie',
                rating: 'HD',
                genre: 'Prédicas y Devocionales',
                overview: 'Predicaciones dominicales en español del Dr. Charles Stanley sobre la vida cristiana y el Espíritu Santo.',
                poster: 'https://images.unsplash.com/photo-1504052434569-70ad5836ab65?w=600&q=80',
                backdrop: 'https://images.unsplash.com/photo-1504052434569-70ad5836ab65?w=1280&q=80',
                hasSpanish: true,
                archiveEpisodes: sermonFiles.map((name, idx) => ({
                  season: 1,
                  episode: idx + 1,
                  title: cleanEpTitle(name).replace(/\s*[–-]\s*Dr\. Charles Stanley$/i, ''),
                  mp4Url: `https://archive.org/download/en-contacto-stanley-videos-oct-nov-2026/${encodeURIComponent(name)}`,
                })),
              });
            }
            if (radioFiles.length > 0) {
              cleanCards.push({
                id: 'arch-charles-stanley-radio',
                type: 'series',
                title: 'En Contacto — Devocionales en Radio',
                titleEs: 'En Contacto • Hoy en Radio (Charles Stanley)',
                year: 'Serie',
                rating: 'HD',
                genre: 'Prédicas y Devocionales',
                overview: 'Devocionales diarios en español del pastor Charles Stanley.',
                poster: 'https://images.unsplash.com/photo-1478737270239-2f02b77fc618?w=600&q=80',
                backdrop: 'https://images.unsplash.com/photo-1478737270239-2f02b77fc618?w=1280&q=80',
                hasSpanish: true,
                archiveEpisodes: radioFiles.map((name, idx) => ({
                  season: 1,
                  episode: idx + 1,
                  title: cleanEpTitle(name).replace(/\s*-\s*Hoy En Radio$/i, ''),
                  mp4Url: `https://archive.org/download/en-contacto-stanley-videos-oct-nov-2026/${encodeURIComponent(name)}`,
                })),
              });
            }
          } catch {}

          // 3. Restauración Final — Estudios Bíblicos agrupados en 1 sola tarjeta limpia
          try {
            const rfQuery = '"Temp." AND (Dios OR orar OR Biblia OR Cristo OR fe) AND language:(spa OR Spanish) AND mediatype:movies';
            const rfRes = await fetch(`https://archive.org/advancedsearch.php?q=${encodeURIComponent(rfQuery)}&fl[]=identifier,title&rows=30&output=json`);
            const rfDocs = (await rfRes.json())?.response?.docs || [];
            const rfResolved = await Promise.all(rfDocs.map(async (d) => {
              if (!d?.identifier) return null;
              try {
                const fr = await fetch(`https://archive.org/metadata/${encodeURIComponent(d.identifier)}/files`);
                const mp4s = ((await fr.json())?.result || []).filter((f) => String(f.name || '').toLowerCase().endsWith('.mp4'));
                if (!mp4s.length) return null;
                mp4s.sort((a, b) => (Number(b.size) || 0) - (Number(a.size) || 0));
                const cleanTitle = String(d.title || '')
                  .replace(/^\d+\.\s*/, '')
                  .replace(/\s*-\s*Temp(?:orada)?\.?\s*\d+\s*\(N°\s*\d+\)\s*$/i, '')
                  .replace(/\s*\(N°\s*\d+\)\s*$/i, '')
                  .trim();
                return {
                  title: cleanTitle || d.title,
                  mp4Url: `https://archive.org/download/${encodeURIComponent(d.identifier)}/${encodeURIComponent(mp4s[0].name)}`,
                };
              } catch { return null; }
            }));
            const rfEps = rfResolved.filter(Boolean);
            if (rfEps.length > 0) {
              cleanCards.push({
                id: 'arch-restauracion-final',
                type: 'series',
                title: 'Restauración Final — Estudios Bíblicos',
                titleEs: 'Restauración Final • Estudios Bíblicos',
                year: 'Serie',
                rating: 'HD',
                genre: 'Prédicas y Devocionales',
                overview: `Serie de ${rfEps.length} enseñanzas prácticas sobre la fe, la oración y la vida cristiana.`,
                poster: 'https://images.unsplash.com/photo-1490730141103-6cac27aaab94?w=600&q=80',
                backdrop: 'https://images.unsplash.com/photo-1490730141103-6cac27aaab94?w=1280&q=80',
                hasSpanish: true,
                archiveEpisodes: rfEps.map((ep, idx) => ({ season: 1, episode: idx + 1, title: ep.title, mp4Url: ep.mp4Url })),
              });
            }
          } catch {}

          // 4. Enseñanza Paul Washer (limpia, sin miniatura fea)
          cleanCards.push({
            id: 'arch-paul-washer-cuerpo',
            type: 'movie',
            title: 'Paul Washer — Dones y Unidad en Cristo',
            titleEs: 'Paul Washer • El Cuerpo de Cristo',
            year: 'Prédica',
            rating: 'HD',
            genre: 'Prédicas y Devocionales',
            overview: 'Enseñanza expositiva sobre los dones espirituales y la unidad en la iglesia.',
            poster: 'https://images.unsplash.com/photo-1455390582262-044cdead277a?w=600&q=80',
            backdrop: 'https://images.unsplash.com/photo-1455390582262-044cdead277a?w=1280&q=80',
            mp4Url: 'https://archive.org/download/en-el-cuerpo-de-cristo-hay-variedad-predicacion-dones-espirituales-necesidades/En%20el%20cuerpo%20de%20Cristo%20hay%20variedad%20%20Predicaci%C3%B3n%2C%20dones%20espirituales%20y%20necesidades.mp4',
            hasSpanish: true,
          });
        }
        items = cleanCards;
      } catch {
        items = [];
      }
    } else if (custom === 'deportes') {
      if (skip === 0) {
        const sportMovies = await fetchCuratedMetas('movie', CURATED_SPORTS, 'Deportes');
        const liveSports = [
          {
            id: 'live-as3-sport',
            title: 'AS3 Sport TV (En Vivo)',
            titleEs: '🔴 AS3 Sport TV (En Vivo)',
            overview: 'Canal deportivo en vivo en español en alta definición.',
            poster: 'https://images.unsplash.com/photo-1461896836934-ffe607ba8211?w=600&q=80',
            backdrop: 'https://images.unsplash.com/photo-1461896836934-ffe607ba8211?w=1280&q=80',
            liveUrl: 'https://streamtv.as3sport.online:3394/hybrid/play.m3u8',
          },
          {
            id: 'live-pluto-deportes',
            title: 'Pluto TV Deportes (En Vivo)',
            titleEs: '🔴 Pluto TV Deportes (En Vivo)',
            overview: 'Canal deportivo gratuito en español con programas, resúmenes y eventos.',
            poster: 'https://images.unsplash.com/photo-1574629810360-7efbbe195018?w=600&q=80',
            backdrop: 'https://images.unsplash.com/photo-1574629810360-7efbbe195018?w=1280&q=80',
            liveUrl: plutoLiveUrl('5dcde07af1c85b0009b18651'),
          },
          {
            id: 'live-mlb',
            title: 'MLB Channel (En Vivo)',
            titleEs: '🔴 MLB • Béisbol (En Vivo)',
            overview: 'Canal oficial FAST de béisbol con partidos clásicos, análisis y resúmenes de Grandes Ligas.',
            poster: 'https://images.unsplash.com/photo-1508344928928-7165b67de128?w=600&q=80',
            backdrop: 'https://images.unsplash.com/photo-1508344928928-7165b67de128?w=1280&q=80',
            liveUrl: plutoLiveUrl('5e66968a70f34c0007d050be'),
          },
          {
            id: 'live-tennis',
            title: 'Tennis Channel (En Vivo)',
            titleEs: '🔴 Tennis Channel • Tenis (En Vivo)',
            overview: 'Programación continua de tenis, torneos y resúmenes en alta definición.',
            poster: 'https://images.unsplash.com/photo-1554068865-24cecd4e34b8?w=600&q=80',
            backdrop: 'https://images.unsplash.com/photo-1554068865-24cecd4e34b8?w=1280&q=80',
            liveUrl: 'https://cdn-ue1-prod.tsv2.amagi.tv/linear/amg01444-tennischannelth-tennischannelnl-samsungnl/playlist.m3u8',
          },
          {
            id: 'live-rally',
            title: 'Rally TV (En Vivo)',
            titleEs: '🔴 Rally TV • Automovilismo (En Vivo)',
            overview: 'Carreras de rallies y automovilismo en alta definición.',
            poster: 'https://images.unsplash.com/photo-1568605117036-5fe5e7bab0b7?w=600&q=80',
            backdrop: 'https://images.unsplash.com/photo-1568605117036-5fe5e7bab0b7?w=1280&q=80',
            liveUrl: 'https://rally-tv-live.akamaized.net/hls/live/2117704/RallyTV-Pri/master.m3u8',
          },
          {
            id: 'live-floracing',
            title: 'FloRacing (En Vivo)',
            titleEs: '🔴 FloRacing • Carreras de Autos (En Vivo)',
            overview: 'Carreras de autos en pista y óvalos en alta definición.',
            poster: 'https://images.unsplash.com/photo-1541447271487-09612b3f49f7?w=600&q=80',
            backdrop: 'https://images.unsplash.com/photo-1541447271487-09612b3f49f7?w=1280&q=80',
            liveUrl: 'https://amg02278-amg02278c1-flosports-worldwide-7592.playouts.now.amagi.tv/playlist.m3u8',
          },
          {
            id: 'live-horsetv',
            title: 'Horse TV (En Vivo)',
            titleEs: '🔴 Horse TV • Equitación (En Vivo)',
            overview: 'Canal dedicado a la equitación y competencias ecuestres.',
            poster: 'https://images.unsplash.com/photo-1553284965-83fd3e82fa5a?w=600&q=80',
            backdrop: 'https://images.unsplash.com/photo-1553284965-83fd3e82fa5a?w=1280&q=80',
            liveUrl: 'https://a-cdn.klowdtv.com/live2/horsetv_720p/playlist.m3u8',
          },
          {
            id: 'live-skyracing',
            title: 'Sky Racing 1 (En Vivo)',
            titleEs: '🔴 Sky Racing 1 • Carreras de Caballos (En Vivo)',
            overview: 'Transmisión continua de carreras de caballos e hípica.',
            poster: 'https://images.unsplash.com/photo-1534307671554-9a6d81f4d629?w=600&q=80',
            backdrop: 'https://images.unsplash.com/photo-1534307671554-9a6d81f4d629?w=1280&q=80',
            liveUrl: 'https://636ffd31f0e12.streamlock.net/RacingStream1/RacingStream1/playlist.m3u8',
          },
          {
            id: 'live-30a-golf',
            title: '30A Golf Kingdom (En Vivo)',
            titleEs: '🔴 30A Golf Kingdom • Golf (En Vivo)',
            overview: 'Torneos, técnicas y programación continua dedicada al golf.',
            poster: 'https://images.unsplash.com/photo-1535131749006-b7f58c99034b?w=600&q=80',
            backdrop: 'https://images.unsplash.com/photo-1535131749006-b7f58c99034b?w=1280&q=80',
            liveUrl: 'https://30a-tv.com/feeds/vidaa/golf.m3u8',
          },
          {
            id: 'live-bellator-mma',
            title: 'Bellator MMA (En Vivo)',
            titleEs: '🔴 Bellator MMA • Combates (En Vivo)',
            overview: 'Peleas históricas y eventos completos de Bellator MMA.',
            poster: 'https://images.unsplash.com/photo-1549719386-74dfcbf7dbed?w=600&q=80',
            backdrop: 'https://images.unsplash.com/photo-1549719386-74dfcbf7dbed?w=1280&q=80',
            liveUrl: plutoLiveUrl('5ebc8688f3697d00072f7cf8'),
          },
          {
            id: 'live-glory-kickboxing',
            title: 'Glory Kickboxing (En Vivo)',
            titleEs: '🔴 Glory Kickboxing • Combate (En Vivo)',
            overview: 'Eventos y combates profesionales de kickboxing de Glory.',
            poster: 'https://images.unsplash.com/photo-1517438322307-e67111335449?w=600&q=80',
            backdrop: 'https://images.unsplash.com/photo-1517438322307-e67111335449?w=1280&q=80',
            liveUrl: 'https://6f972d29.wurl.com/master/f36d25e7e52f1ba8d7e56eb859c636563214f541/UmFrdXRlblRWLWV1X0dsb3J5S2lja2JveGluZ19ITFM/playlist.m3u8',
          },
          {
            id: 'live-pluto-esports',
            title: 'Pluto TV E-Sports (En Vivo)',
            titleEs: '🔴 Pluto TV E-Sports • Gaming y Torneos (En Vivo)',
            overview: 'Competencias profesionales de videojuegos y eSports las 24 horas.',
            poster: 'https://images.unsplash.com/photo-1542751371-adc38448a05e?w=600&q=80',
            backdrop: 'https://images.unsplash.com/photo-1542751371-adc38448a05e?w=1280&q=80',
            liveUrl: plutoLiveUrl('5ff3934600d4c7000733ff49'),
          },
          {
            id: 'live-pluto-snooker',
            title: 'Pluto TV Snooker 900 (En Vivo)',
            titleEs: '🔴 Pluto TV Snooker 900 • Billar (En Vivo)',
            overview: 'Torneos y partidas profesionales de snooker y billar en vivo.',
            poster: 'https://images.unsplash.com/photo-1544636331-e26879cd4d9b?w=600&q=80',
            backdrop: 'https://images.unsplash.com/photo-1544636331-e26879cd4d9b?w=1280&q=80',
            liveUrl: plutoLiveUrl('639b4f75d3d35c0007d37b30'),
          },
        ].map((ch) => ({
          ...ch,
          type: 'movie',
          year: 'EN VIVO',
          duration: '24/7',
          category: 'Deportes',
          genre: 'Deportes • En Vivo',
          rating: 'HD',
          cast: [],
          hasSpanish: true,
          isLive: true,
        }));
        items = [...liveSports, ...sportMovies];
      }
    } else if (custom === 'documentales') {
      const curated = skip === 0 ? await fetchCuratedMetas('movie', CURATED_DOCUMENTARIES, 'Documentales e Historia') : [];
      const offsets = [skip, skip + 50];
      const [docMetas, histMetas] = await Promise.all([
        fetchCinemetaPages('movie', 'Documentary', offsets),
        fetchCinemetaPages('movie', 'History', offsets),
      ]);
      const interleaved = [];
      const maxLen = Math.max(docMetas.length, histMetas.length);
      for (let i = 0; i < maxLen; i++) {
        if (docMetas[i]) interleaved.push(mapCinemetaItem({ ...docMetas[i], type: 'movie' }, 'Documentales e Historia'));
        if (histMetas[i]) interleaved.push(mapCinemetaItem({ ...histMetas[i], type: 'movie' }, 'Documentales e Historia'));
      }
      const seen = new Set(curated.map((x) => x.id));
      items = [...curated, ...interleaved.filter((x) => {
        if (seen.has(x.id)) return false;
        seen.add(x.id);
        return true;
      })];
    } else if (custom === 'ciencia') {
      const liveScience = skip === 0
        ? [
            {
              id: 'live-discovery-science',
              title: 'Discovery Science Latinoamérica (En Vivo)',
              titleEs: '🔴 Discovery Science • Ciencia y Tecnología (En Vivo)',
              overview: 'Programación continua sobre ciencia, tecnología, IA, espacio y descubrimientos.',
              poster: 'https://images.unsplash.com/photo-1518770660439-4636190af475?w=600&q=80',
              backdrop: 'https://images.unsplash.com/photo-1518770660439-4636190af475?w=1280&q=80',
              liveUrl: 'https://cdnbarinas.tvzamora.com/dscience/index.m3u8',
            },
            {
              id: 'live-cosmos-tv',
              title: 'Cosmos TV (En Vivo)',
              titleEs: '🔴 Cosmos TV • Universo y Ciencia (En Vivo)',
              overview: 'Canal en español dedicado al universo, astronomía, ciencia y tecnología.',
              poster: 'https://images.unsplash.com/photo-1462331940025-496dfbfc7564?w=600&q=80',
              backdrop: 'https://images.unsplash.com/photo-1462331940025-496dfbfc7564?w=1280&q=80',
              liveUrl: 'https://video.hostingcaaguazu.com:19360/cosmostv/cosmostv.m3u8',
            },
            {
              id: 'live-pluto-science',
              title: 'Pluto TV Science (En Vivo)',
              titleEs: '🔴 Pluto TV Science • Ciencia e Innovación (En Vivo)',
              overview: 'Documentales y programas sobre avances científicos, física, espacio y tecnología.',
              poster: 'https://images.unsplash.com/photo-1507413245164-6160d8298b31?w=600&q=80',
              backdrop: 'https://images.unsplash.com/photo-1507413245164-6160d8298b31?w=1280&q=80',
              liveUrl: plutoLiveUrl('563a970aa1a1f7fe7c9daad7'),
            },
            {
              id: 'live-smithsonian-selects',
              title: 'Smithsonian Channel Selects (En Vivo)',
              titleEs: '🔴 Smithsonian Selects • Ciencia y Universo (En Vivo)',
              overview: 'Documentales del Smithsonian sobre exploración espacial, ciencia, historia y naturaleza.',
              poster: 'https://images.unsplash.com/photo-1451187580459-43490279c0fa?w=600&q=80',
              backdrop: 'https://images.unsplash.com/photo-1451187580459-43490279c0fa?w=1280&q=80',
              liveUrl: plutoLiveUrl('5f21ea08007a49000762d349'),
            },
            {
              id: 'live-inwonder',
              title: 'InWonder (En Vivo)',
              titleEs: '🔴 InWonder • Tecnología y Avances (En Vivo)',
              overview: 'Historias sobre innovación, inteligencia artificial, robótica y futuro.',
              poster: 'https://images.unsplash.com/photo-1485827404703-89b55fcc595e?w=600&q=80',
              backdrop: 'https://images.unsplash.com/photo-1485827404703-89b55fcc595e?w=1280&q=80',
              liveUrl: 'https://amg00861-terninternation-inwonder-samsungau-1k63k.amagi.tv/playlist/amg00861-terninternation-inwonder-samsungau/playlist.m3u8',
            },
          ].map((ch) => ({
            ...ch,
            type: 'tv',
            year: 'EN VIVO',
            rating: 'LIVE',
            genre: 'Ciencia y Tecnología',
            isLive: true,
          }))
        : [];
      const offsets = [skip, skip + 50];
      const [sciFiMetas, docMetas] = await Promise.all([
        fetchCinemetaPages('movie', 'Sci-Fi', offsets),
        fetchCinemetaPages('movie', 'Documentary', offsets),
      ]);
      const sciKeywords = /\b(ai|artificial|inteligencia|robot|cyber|tech|tecnolog|space|espacio|universe|universo|cosmos|mars|marte|nasa|quantum|cuántic|science|ciencia|future|futuro|matrix|neural|algorithm|algoritmo|computer|computador|physics|física|astron|planet|planeta|galaxy|galaxia|interstellar|apollo|moon|luna|solar)\b/i;
      const combined = [...docMetas, ...sciFiMetas].filter((m) =>
        sciKeywords.test(`${m.name || ''} ${m.description || ''}`)
      );
      const seen = new Set();
      const vodItems = [];
      for (const m of combined) {
        if (!m?.id || seen.has(m.id)) continue;
        seen.add(m.id);
        vodItems.push(mapCinemetaItem({ ...m, type: 'movie' }, 'Ciencia y Tecnología'));
      }
      await enrichWithSpanishTitles(vodItems);
      items = [...liveScience, ...vodItems];
    } else if (custom === 'noticias') {
      items = skip === 0
        ? [
            {
              id: 'live-news-pe',
              title: 'Latina Noticias 24/7 (Perú)',
              titleEs: '🇵🇪 Perú • Latina Noticias 24/7 (En Vivo)',
              overview: 'Noticias del Perú y el mundo las 24 horas.',
              poster: 'https://images.unsplash.com/photo-1504711434969-e33886168f5c?w=600&q=80',
              backdrop: 'https://images.unsplash.com/photo-1504711434969-e33886168f5c?w=1280&q=80',
              liveUrl: 'https://dai.google.com/linear/hls/event/oYQGDqEGTmGdHE_fz9oLlg/master.m3u8',
            },
            {
              id: 'live-news-ar',
              title: 'Canal 26 (Argentina)',
              titleEs: '🇦🇷 Argentina • Canal 26 Noticias (En Vivo)',
              overview: 'Actualidad, economía y noticias de Argentina en vivo.',
              poster: 'https://images.unsplash.com/photo-1585829365295-ab7cd400c167?w=600&q=80',
              backdrop: 'https://images.unsplash.com/photo-1585829365295-ab7cd400c167?w=1280&q=80',
              liveUrl: 'https://stream-gtlc.telecentro.net.ar/hls/canal26hls/main.m3u8',
            },
            {
              id: 'live-news-cl',
              title: 'T13 En Vivo (Chile)',
              titleEs: '🇨🇱 Chile • T13 En Vivo (En Vivo)',
              overview: 'Señal informativa continua de Canal 13 Chile.',
              poster: 'https://images.unsplash.com/photo-1495020689067-958852a7765e?w=600&q=80',
              backdrop: 'https://images.unsplash.com/photo-1495020689067-958852a7765e?w=1280&q=80',
              liveUrl: 'https://redirector.dps.live/hls/t13/playlist.m3u8',
            },
            {
              id: 'live-news-ec',
              title: 'Ecotel TV (Ecuador)',
              titleEs: '🇪🇨 Ecuador • Ecotel TV Noticias (En Vivo)',
              overview: 'Noticias y programación informativa desde Ecuador.',
              poster: 'https://images.unsplash.com/photo-1526470608268-f674ce90ebd4?w=600&q=80',
              backdrop: 'https://images.unsplash.com/photo-1526470608268-f674ce90ebd4?w=1280&q=80',
              liveUrl: 'https://ecoteltv.streamseguro.com:5443/LiveApp/streams/streaming.m3u8',
            },
            {
              id: 'live-news-hn',
              title: 'Buendia TV (Honduras)',
              titleEs: '🇭🇳 Honduras • Buendía TV Noticias (En Vivo)',
              overview: 'Información y actualidad nacional desde Honduras.',
              poster: 'https://images.unsplash.com/photo-1504711434969-e33886168f5c?w=600&q=80',
              backdrop: 'https://images.unsplash.com/photo-1504711434969-e33886168f5c?w=1280&q=80',
              liveUrl: 'https://novacasthd.com/hls/buendiamundo/index.m3u8',
            },
            {
              id: 'live-news-do',
              title: 'De Último Minuto TV (República Dominicana)',
              titleEs: '🇩🇴 Rep. Dominicana • De Último Minuto TV (En Vivo)',
              overview: 'Noticias de última hora desde República Dominicana.',
              poster: 'https://images.unsplash.com/photo-1585829365295-ab7cd400c167?w=600&q=80',
              backdrop: 'https://images.unsplash.com/photo-1585829365295-ab7cd400c167?w=1280&q=80',
              liveUrl: 'https://soportedvb.click:3620/live/deultimominutomedialive.m3u8',
            },
            {
              id: 'live-news-bo',
              title: 'UMSA TVU LP (Bolivia)',
              titleEs: '🇧🇴 Bolivia • TVU Noticias (En Vivo)',
              overview: 'Noticias, cultura y actualidad desde La Paz, Bolivia.',
              poster: 'https://images.unsplash.com/photo-1495020689067-958852a7765e?w=600&q=80',
              backdrop: 'https://images.unsplash.com/photo-1495020689067-958852a7765e?w=1280&q=80',
              liveUrl: 'https://edge.enhdtv.com/8190/index.m3u8',
            },
            {
              id: 'live-news-co',
              title: 'Noticias RCN (Colombia)',
              titleEs: '🇨🇴 Colombia • Noticias RCN (En Vivo)',
              overview: 'Señal informativa 24 horas de Noticias RCN Colombia.',
              poster: 'https://images.unsplash.com/photo-1526470608268-f674ce90ebd4?w=600&q=80',
              backdrop: 'https://images.unsplash.com/photo-1526470608268-f674ce90ebd4?w=1280&q=80',
              liveUrl: plutoLiveUrl('67d9b0ebc290c9499046e88f'),
            },
            {
              id: 'live-news-ve',
              title: 'Telesur HD (Venezuela)',
              titleEs: '🇻🇪 Venezuela • Telesur HD (En Vivo)',
              overview: 'Noticias de Venezuela y América Latina en alta definición.',
              poster: 'https://images.unsplash.com/photo-1504711434969-e33886168f5c?w=600&q=80',
              backdrop: 'https://images.unsplash.com/photo-1504711434969-e33886168f5c?w=1280&q=80',
              liveUrl: 'https://mblesmain01.telesur.ultrabase.net/mbliveMain/hd/playlist.m3u8',
            },
            {
              id: 'live-news-py',
              title: 'A24 Paraguay (Paraguay)',
              titleEs: '🇵🇾 Paraguay • A24 Noticias (En Vivo)',
              overview: 'Noticias continuas y análisis desde Paraguay.',
              poster: 'https://images.unsplash.com/photo-1585829365295-ab7cd400c167?w=600&q=80',
              backdrop: 'https://images.unsplash.com/photo-1585829365295-ab7cd400c167?w=1280&q=80',
              liveUrl: 'https://a24-live.argosworkspace.com/a24/index.m3u8',
            },
            {
              id: 'live-news-mx',
              title: 'ADN 40 (México)',
              titleEs: '🇲🇽 México • ADN 40 Noticias (En Vivo)',
              overview: 'Información, debate y noticias de México las 24 horas.',
              poster: 'https://images.unsplash.com/photo-1495020689067-958852a7765e?w=600&q=80',
              backdrop: 'https://images.unsplash.com/photo-1495020689067-958852a7765e?w=1280&q=80',
              liveUrl: 'https://mdstrm.com/live-stream-playlist/60b578b060947317de7b57ac.m3u8',
            },
            {
              id: 'live-news-es',
              title: 'RTVE 24 Horas (España)',
              titleEs: '🇪🇸 España • RTVE 24 Horas (En Vivo)',
              overview: 'Canal internacional de noticias de Televisión Española.',
              poster: 'https://images.unsplash.com/photo-1526470608268-f674ce90ebd4?w=600&q=80',
              backdrop: 'https://images.unsplash.com/photo-1526470608268-f674ce90ebd4?w=1280&q=80',
              liveUrl: 'https://rtvelivestream.rtve.es/rtvesec/24h/24h_main_dvr.m3u8',
            },
          ].map((ch) => ({
            ...ch,
            type: 'tv',
            year: 'EN VIVO',
            rating: 'LIVE',
            genre: 'Noticias del Mundo',
            isLive: true,
          }))
        : [];
    } else if (custom === 'crimen') {
      const offsets = [skip, skip + 50];
      const [crimeMovies, crimeSeries] = await Promise.all([
        fetchCinemetaPages('movie', 'Crime', offsets),
        fetchCinemetaPages('series', 'Crime', offsets),
      ]);
      const interleaved = [];
      const maxLen = Math.max(crimeSeries.length, crimeMovies.length);
      for (let i = 0; i < maxLen; i++) {
        if (crimeSeries[i]) interleaved.push(mapCinemetaItem({ ...crimeSeries[i], type: 'series' }, 'Policiales y Crimen'));
        if (crimeMovies[i]) interleaved.push(mapCinemetaItem({ ...crimeMovies[i], type: 'movie' }, 'Policiales y Crimen'));
      }
      items = interleaved;
    } else if (custom === 'novelas') {
      items = skip === 0 ? await fetchCuratedMetas('series', CURATED_NOVELAS, 'Novelas') : [];
    } else if (custom === 'retro') {
      const curated = skip === 0
        ? await fetchCuratedMetas(type, type === 'series' ? CURATED_RETRO_SERIES : CURATED_RETRO_MOVIES, type === 'series' ? 'Series Retro' : 'Películas Retro')
        : [];
      curated.forEach((c) => { c.hasSpanish = true; });
      const offsets = [skip, skip + 50];
      const extraMetas = (await fetchCinemetaPages(type, '', offsets)).filter((m) => {
        const y = parseInt((m.releaseInfo || '').slice(0, 4), 10);
        return y > 1940 && y <= 1999;
      });
      const extraItems = extraMetas.map((m) => mapCinemetaItem({ ...m, type }, type === 'series' ? 'Series Retro' : 'Películas Retro'));
      const filteredExtra = extraItems.length > 0 ? await filterSpanishAudioItems(extraItems, 24) : [];
      await enrichWithSpanishTitles(filteredExtra);
      const seen = new Set(curated.map((x) => x.id));
      items = [...curated, ...filteredExtra.filter((x) => !seen.has(x.id))];
    } else if (custom === 'anime') {
      const curated = skip === 0 ? await fetchCuratedMetas('series', CURATED_ANIME, 'Anime') : [];
      curated.forEach((c) => { c.hasSpanish = true; });
      const offsets = [skip, skip + 50, skip + 100];
      const extraMetas = await fetchCinemetaPages('series', 'Animation', offsets);
      const extraItems = extraMetas.map((m) => mapCinemetaItem({ ...m, type: 'series' }, 'Anime'));
      const filteredExtra = extraItems.length > 0 ? await filterSpanishAudioItems(extraItems, 24) : [];
      await enrichWithSpanishTitles(filteredExtra);
      const seen = new Set(curated.map((x) => x.id));
      items = [...curated, ...filteredExtra.filter((x) => !seen.has(x.id))];
    } else {
      // Pull up to 8 pages for Comedy so it reaches ~30-36 verified titles; 4 pages for other genres
      const offsets = genre === 'Comedy'
        ? [skip, skip + 50, skip + 100, skip + 150, skip + 200, skip + 250, skip + 300, skip + 350]
        : [skip, skip + 50, skip + 100, skip + 150];
      const metas = await fetchCinemetaPages(type, genre, offsets);
      const vodMetas = metas.map((m) => mapCinemetaItem({ ...m, type }, genre || 'Tendencias'));
      if (genre === 'Music' && skip === 0) {
        const musicConcerts = [];
        try {
          const mwRes = await fetch('https://archive.org/metadata/marcos-witt-25-conmemorativo_202606/files');
          const mwFiles = ((await mwRes.json())?.result || [])
            .map((f) => String(f.name || ''))
            .filter((n) => n.toLowerCase().endsWith('.mp4') && !n.toLowerCase().endsWith('.ia.mp4'));
          if (mwFiles.length > 0) {
            musicConcerts.push({
              id: 'arch-marcos-witt-25',
              type: 'series',
              title: 'Marcos Witt — 25 Años Conmemorativo',
              titleEs: 'Marcos Witt • 25 Años (Concierto)',
              year: 'Concierto',
              rating: 'HD',
              genre: 'Música y Conciertos',
              overview: 'Concierto conmemorativo de alabanza y adoración en vivo de Marcos Witt.',
              poster: 'https://images.unsplash.com/photo-1511671782779-c97d3d27a1d4?w=600&q=80',
              backdrop: 'https://images.unsplash.com/photo-1511671782779-c97d3d27a1d4?w=1280&q=80',
              hasSpanish: true,
              archiveEpisodes: mwFiles.map((name, idx) => ({
                season: 1,
                episode: idx + 1,
                title: `Marcos Witt 25 Años — Parte ${idx + 1}`,
                mp4Url: `https://archive.org/download/marcos-witt-25-conmemorativo_202606/${encodeURIComponent(name)}`,
              })),
            });
          }
        } catch {}

        const jarFiles = ['JAR AYER TE VI.mp4', 'JAR AYER TE VI3.mp4', 'JAR AYER TE VI4.mp4', 'JAR AYER TE VI6.mp4', 'JAR AYER TE VI7.mp4'];
        musicConcerts.push({
          id: 'arch-jar-ayer-te-vi',
          type: 'series',
          title: 'Jesús Adrián Romero — Ayer Te Vi',
          titleEs: 'Jesús Adrián Romero • Ayer Te Vi (Concierto)',
          year: 'Concierto',
          rating: 'HD',
          genre: 'Música y Conciertos',
          overview: 'DVD concierto en vivo de Jesús Adrián Romero: Ayer Te Vi... Fue Más Claro Que La Luna (5 partes).',
          poster: 'https://images.unsplash.com/photo-1501386761578-eac5c94b800a?w=600&q=80',
          backdrop: 'https://images.unsplash.com/photo-1501386761578-eac5c94b800a?w=1280&q=80',
          hasSpanish: true,
          archiveEpisodes: jarFiles.map((name, idx) => ({
            season: 1,
            episode: idx + 1,
            title: `Ayer Te Vi — Parte ${idx + 1}`,
            mp4Url: `https://archive.org/download/jar-ayer-te-vi/${encodeURIComponent(name)}`,
          })),
        });

        musicConcerts.push({
          id: 'arch-miel-pentecostes',
          type: 'movie',
          title: 'Miel San Marcos — Pentecostés (En Vivo)',
          titleEs: 'Miel San Marcos • Pentecostés (Concierto Completo)',
          year: '2017',
          rating: 'HD',
          genre: 'Música y Conciertos',
          overview: 'Concierto completo oficial Pentecostés de Miel San Marcos en vivo.',
          poster: 'https://images.unsplash.com/photo-1470229722913-7c0e2dbbafd3?w=600&q=80',
          backdrop: 'https://images.unsplash.com/photo-1470229722913-7c0e2dbbafd3?w=1280&q=80',
          mp4Url: `https://archive.org/download/pentecoste-s-concierto-completo-video-oficial-miel-san-marcos-an-o-2017_202111/${encodeURIComponent('PENTECOSTÉS  CONCIERTO COMPLETO - VIDEO OFICIAL -  MIEL SAN MARCOS - AÑO 2017.mp4')}`,
          hasSpanish: true,
        });

        musicConcerts.push({
          id: 'arch-miel-toda-la-noche',
          type: 'movie',
          title: 'Miel San Marcos — Toda La Noche Sin Parar',
          titleEs: 'Miel San Marcos • Toda La Noche Sin Parar (En Vivo)',
          year: 'Concierto',
          rating: 'HD',
          genre: 'Música y Conciertos',
          overview: 'Mix de alabanza en vivo de Miel San Marcos.',
          poster: 'https://images.unsplash.com/photo-1514525253161-7a46d19cd819?w=600&q=80',
          backdrop: 'https://images.unsplash.com/photo-1514525253161-7a46d19cd819?w=1280&q=80',
          mp4Url: `https://archive.org/download/toda-la-noche-sin-parar-mix-miel-san-marcos/${encodeURIComponent('Toda La Noche Sin Parar mix - Miel san Marcos.mp4')}`,
          hasSpanish: true,
        });

        items = [...musicConcerts, ...vodMetas];
      } else {
        items = vodMetas;
      }
    }

    items = items.filter((x) => !BLOCKED_IMDB_IDS.has(x.id));

    // Keep only titles with verified Spanish audio OR English + Spanish subtitles (cached 24h on Oracle)
    if (custom !== 'novelas' && custom !== 'deportes' && custom !== 'noticias' && custom !== 'predicas' && custom !== 'cristianas' && custom !== 'anime' && custom !== 'retro' && items.length > 0) {
      const directItems = items.filter((x) => (x.isLive && !deadLiveChannels.has(x.id)) || x.mp4Url || (Array.isArray(x.archiveEpisodes) && x.archiveEpisodes.length > 0));
      const vodOnly = items.filter((x) => !x.isLive && !x.mp4Url && !(Array.isArray(x.archiveEpisodes) && x.archiveEpisodes.length > 0));
      const filteredVod = vodOnly.length > 0 ? await filterSpanishAudioItems(vodOnly, 36) : [];
      await enrichWithSpanishTitles(filteredVod);
      items = [...directItems, ...filteredVod];
    } else if (items.length > 0) {
      items = items.filter((x) => !x.isLive || !deadLiveChannels.has(x.id));
    }

    if (items.length > 0) {
      recordRecentCatalogItems(items);
    }
    const payload = { source: 'cinemeta', items };
    if (items.length > 0) {
      catalogCache.set(cacheKey, { payload, expiresAt: Date.now() + CATALOG_TTL_MS });
      persistCatalogCacheSoon();
    }
    return payload;
  })();

  catalogInFlight.set(cacheKey, buildPromise);
  try {
    const payload = await buildPromise;
    return res.json(payload);
  } catch (err) {
    console.error('Cinemeta error:', err.message);
    return res.json(cached?.payload || { source: 'error', items: [] });
  } finally {
    catalogInFlight.delete(cacheKey);
  }
});

app.get('/api/translate', async (req, res) => {
  const text = String(req.query.text || '').trim();
  if (!text) return res.json({ text: '' });
  try {
    const r = await fetch(
      `https://translate.googleapis.com/translate_a/single?client=gtx&sl=en&tl=es&dt=t&q=${encodeURIComponent(text)}`
    );
    const d = await r.json();
    const translated = (d[0] || []).map((c) => c[0]).join('');
    return res.json({ text: translated || text });
  } catch {
    return res.json({ text });
  }
});

const DEFAULT_TRACKERS = [
  'udp://tracker.opentrackr.org:1337/announce',
  'http://tracker.opentrackr.org:1337/announce',
  'udp://open.stealth.si:80/announce',
  'udp://tracker.torrent.eu.org:451/announce',
  'udp://open.demonii.com:1337/announce',
  'udp://exodus.desync.com:6969/announce',
  'http://tracker.qu.ax:6969/announce',
  'https://tracker.aburaya.live:443/announce',
];

function parseSeeds(text) {
  const m = text.match(/👤\s*(\d+)/);
  return m ? parseInt(m[1], 10) : 1;
}

const SUB_LANG_TOKEN_RE = '(?:forz(?:ado)?|forced|vose|esp|spa|eng|ing|rus|ukr|ita|ger|deu|fre|fra|por|pt|br|lat|latino|espa[ñn]ol|spanish|castellano|us|uk|de|fr|nl|dut|pl|pol|cs|cze|hu|hun|bg|bul|ro|ron|sr|srp|hr|hrv|da|dan|sv|swe|no|nor|fi|fin|tr|tur|ar|ara|he|heb|id|ind|ms|may|th|tha|ja|jpn|ko|kor|zh|chi|vi|vie|alb|mac|slv|gre|ell|y|and)';
const SUB_CLAUSE_RE = new RegExp(`\\b(?:multi[\\s._-]*subs?|vose|subtitulad[oa]s?|subt[ií]tulos?|subt|subs?)\\b(?:[\\s:./(\\[\\]-]+${SUB_LANG_TOKEN_RE}\\b)*\\)?`, 'gi');
const EXPLICIT_SPA_AUDIO_RE = /\b(lat|spa|esp|cast|castellano)\b|latino|español|spanish|🇲🇽|🇦🇷|🇨🇴/i;
const MULTI_AUDIO_HINT_RE = /\b(dubbed|multi[\s._-]*audio|dual[\s._-]*audio|dual)\b/i;
const FOREIGN_FLAGS_RE = /🇬🇧|🇺🇸|🇷🇺|🇯🇵|🇩🇪|🇫🇷|🇮🇹|🇵🇹|🇺🇦|🇰🇷|🇨🇳|🇮🇳|🇳🇱|🇵🇱|🇨🇿|🇭🇺|🇸🇪|🇳🇴|🇹🇷|🇸🇦|🇮🇩|🇹🇭/;

function analyzeStreamSpanish(s) {
  const desc = (s.description || s.title || '').replace(/\n+/g, ' ').trim();
  const filename = s.behaviorHints?.filename || '';
  const combined = `${s.name || ''} ${desc} ${filename}`;
  const cleanedRaw = combined.replace(SUB_CLAUSE_RE, ' ');
  const isMultiSubTagged = /\bmulti[\s._-]*subs?\b/i.test(combined) && !MULTI_AUDIO_HINT_RE.test(cleanedRaw);
  const hasForeignFlags = FOREIGN_FLAGS_RE.test(cleanedRaw);
  const hasExplicitAudioTag = EXPLICIT_SPA_AUDIO_RE.test(cleanedRaw) || MULTI_AUDIO_HINT_RE.test(cleanedRaw);
  const cleaned = (hasForeignFlags && !hasExplicitAudioTag) || isMultiSubTagged
    ? cleanedRaw.replace(/🇪🇸/g, ' ')
    : cleanedRaw;
  const isSubbedOnly = (/\b(vose|subtitulad[oa]s?|subt[ií]tulos?|sub\.?esp|subs?\.?esp)\b/i.test(combined) || isMultiSubTagged)
    && !/\b(dual|latino|castellano)\b|español\s*audio|\bmulti[\s._-]*audio\b/i.test(cleanedRaw);
  const isSpanish = !isSubbedOnly && /\b(lat|spa|esp)\b|latino|español|spanish|castellano|🇪🇸|🇲🇽|🇦🇷|🇨🇴/i.test(cleaned);
  return { desc, filename, cleaned, isSpanish, isSubbedOnly };
}

function scoreStream(s, isCached = false) {
  const { cleaned, isSpanish } = analyzeStreamSpanish(s);
  const text = `${s.name || ''} ${s.description || ''} ${s.title || ''} ${s.behaviorHints?.filename || ''}`.toLowerCase();
  const cleanedLower = cleaned.toLowerCase();
  const seeds = parseSeeds(text);
  if (seeds === 0 && !isCached) return -1000;

  const isLat = /latino|latinoam|🇲🇽|🇦🇷|🇨🇴|\blat\b/.test(cleanedLower);
  const isSpa = isSpanish && /castellano|español|spanish|🇪🇸|\besp\b|\bspa\b/.test(cleanedLower);
  const hasSpanish = isSpanish;
  const hasOtherLang = /english|\beng\b|🇬🇧|🇺🇸|russian|\brus\b|🇷🇺|ukrainian|\bukr\b|🇺🇦|\bmulti\b|\bdual\b/.test(cleanedLower);
  const isPureSpanish = hasSpanish && !hasOtherLang;

  let score = hasSpanish ? 600 : -400;
  if (isPureSpanish) score += 200;
  if (!hasSpanish && /russian|\brus\b|🇷🇺|ukrainian|\bukr\b|🇺🇦/.test(cleanedLower)) score -= 300;
  if (isCached) score += hasDebrid() ? 450 : 150;
  if (isLat) score += 60;
  if (isSpa) score += 40;
  if (/fullbluray|fulluhd|bdremux/.test(text) || (/(?:2160p|4k|uhd)/.test(text) && /remux/.test(text))) score -= 2200;
  else if (/2160p|4k|uhd/.test(text)) score -= 450;
  if (/x265|hevc/.test(text)) score -= 350;
  if (/\.mp4|\.m4v|\.webm/.test(text)) score += hasDebrid() ? 380 : 120;
  else if (/\.mkv/.test(text)) score += 30;
  if (/1080p/.test(text)) score += 45;
  else if (/720p/.test(text)) score += 40;
  if (!isCached) {
    if (seeds < 3) score -= 220;
    else if (seeds >= 10) score += 120;
    score += Math.min(seeds, 80) * 2;
  }
  return score;
}

const streamsCache = new Map();

const metaCache = new Map();

app.get('/api/meta/:type/:id', async (req, res) => {
  const type = req.params.type === 'series' ? 'series' : 'movie';
  const id = req.params.id.split(':')[0];
  const key = `${type}|${id}`;
  if (metaCache.has(key)) return res.json(metaCache.get(key));

  try {
    const r = await fetch(`https://v3-cinemeta.strem.io/meta/${type}/${encodeURIComponent(id)}.json`);
    if (!r.ok) return res.json({ seasons: {} });
    const data = await r.json();
    const videos = (data.meta && Array.isArray(data.meta.videos)) ? data.meta.videos : [];

    const seasons = {};
    for (const v of videos) {
      const s = Number(v.season);
      const e = Number(v.episode || v.number);
      if (!s || s < 1 || !e) continue;
      if (!seasons[s]) seasons[s] = [];
      seasons[s].push({
        id: v.id || `${id}:${s}:${e}`,
        season: s,
        episode: e,
        title: v.name || v.title || `Capítulo ${e}`,
        thumbnail: v.thumbnail || '',
        released: (v.released || v.firstAired || '').slice(0, 10),
      });
    }
    for (const s of Object.keys(seasons)) {
      seasons[s].sort((a, b) => a.episode - b.episode);
    }

    const payload = { id, type, seasons };
    metaCache.set(key, payload);
    return res.json(payload);
  } catch {
    return res.json({ id, type, seasons: {} });
  }
});

// Stream resolver endpoint: prioritizes Spanish/Latino streams from Peerflix & Torrentio
app.get('/api/streams/:type/:id', async (req, res) => {
  const streams = await resolveStreamsForId(req.params.type, req.params.id, false);
  return res.json({ streams });
});

function getOrStartEngine(infoHash) {
  if (activeEnginePromise && activeInfoHash === infoHash) {
    return activeEnginePromise;
  }
  stopActiveTorrent();
  const hashCacheDir = path.join(TORRENT_CACHE_DIR, `${infoHash}-${Date.now()}`);
  fs.mkdirSync(hashCacheDir, { recursive: true });
  const trackers = [...new Set([...(streamTrackersMap.get(infoHash) || []), ...DEFAULT_TRACKERS])];
  const magnet = `magnet:?xt=urn:btih:${infoHash}${trackers.map((t) => `&tr=${encodeURIComponent(t)}`).join('')}`;
  const engine = torrentStream(magnet, {
    tmp: hashCacheDir,
    path: hashCacheDir,
    dht: true,
    trackers,
    verify: false,
  });
  engine._cacheDir = hashCacheDir;
  activeEngine = engine;
  activeInfoHash = infoHash;

  activeEnginePromise = new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      if (activeInfoHash === infoHash) activeEnginePromise = null;
      reject(new Error(`Torrent metadata timeout (${infoHash})`));
    }, 15000);
    engine.on('ready', () => {
      clearTimeout(timer);
      resolve(engine);
    });
    engine.on('error', (err) => {
      clearTimeout(timer);
      if (activeInfoHash === infoHash) activeEnginePromise = null;
      reject(err);
    });
  });

  return activeEnginePromise;
}

function getHighestHlsSeg(dir) {
  try {
    const files = fs.readdirSync(dir);
    let maxSeg = -1;
    for (const f of files) {
      const m = f.match(/^seg_(\d+)\.ts$/);
      if (m) maxSeg = Math.max(maxSeg, Number(m[1]));
    }
    return maxSeg;
  } catch {
    return -1;
  }
}

app.get('/api/hls/:sessionId/:file', (req, res) => {
  const key = sanitizeSessionId(req.params.sessionId);
  const file = String(req.params.file || '');
  if (!/^(playlist\.m3u8|seg_\d+\.ts)$/.test(file)) {
    return res.status(400).send('Invalid HLS file');
  }
  const sess = hlsSessions.get(key);
  if (!sess) {
    return res.status(404).send('HLS session not found');
  }
  sess.lastAccessAt = Date.now();
  res.setHeader('Cache-Control', 'no-cache, no-store, must-revalidate');
  if (file === 'playlist.m3u8' && sess.failed) {
    return res.status(503).send('HLS stream interrupted');
  }
  const segMatch = file.match(/^seg_(\d+)\.ts$/);
  if (segMatch) {
    sess.lastSegReq = Math.max(sess.lastSegReq, Number(segMatch[1]));
    if (sess.paused && sess.ff && getHighestHlsSeg(sess.dir) - sess.lastSegReq < 15) {
      try { sess.ff.kill('SIGCONT'); sess.paused = false; } catch {}
    }
  }
  const targetPath = path.join(sess.dir, file);
  if (!fs.existsSync(targetPath)) {
    return res.status(404).send('Not ready');
  }
  if (file === 'playlist.m3u8') {
    res.setHeader('Content-Type', 'application/vnd.apple.mpegurl');
  } else {
    res.setHeader('Content-Type', 'video/mp2t');
  }
  return res.sendFile(targetPath);
});

function pickVideoFile(engine, reqIdx) {
  const videoRe = /\.(mp4|m4v|mkv|webm|avi|m2ts|ts)$/i;
  const videoFiles = engine.files.filter((f) => videoRe.test(f.name));
  if (reqIdx !== null && engine.files[reqIdx] && videoRe.test(engine.files[reqIdx].name)) {
    return engine.files[reqIdx];
  }
  return videoFiles.length > 0 ? videoFiles.sort((a, b) => b.length - a.length)[0] : null;
}

async function resolveViaRealDebrid(infoHash) {
  const token = debridConfig.realDebridToken;
  if (!token) return null;
  const headers = { Authorization: `Bearer ${token}` };
  const magnet = `magnet:?xt=urn:btih:${infoHash}`;

  const addRes = await fetch('https://api.real-debrid.com/rest/1.0/torrents/addMagnet', {
    method: 'POST',
    headers: { ...headers, 'Content-Type': 'application/x-www-form-urlencoded' },
    body: `magnet=${encodeURIComponent(magnet)}`,
  });
  if (!addRes.ok) throw new Error(`Real-Debrid addMagnet ${addRes.status}`);
  const added = await addRes.json();
  const torrentId = added.id;

  const infoRes = await fetch(`https://api.real-debrid.com/rest/1.0/torrents/info/${torrentId}`, { headers });
  const info = await infoRes.json();
  const videoRe = /\.(mp4|m4v|mkv|webm|avi|m2ts|ts)$/i;
  const videoFiles = (info.files || []).filter((f) => videoRe.test(f.path || ''));
  const target = videoFiles.sort((a, b) => b.bytes - a.bytes)[0] || info.files?.[0];
  if (!target) throw new Error('No video file in Real-Debrid torrent');

  await fetch(`https://api.real-debrid.com/rest/1.0/torrents/selectFiles/${torrentId}`, {
    method: 'POST',
    headers: { ...headers, 'Content-Type': 'application/x-www-form-urlencoded' },
    body: `files=${target.id}`,
  });

  // Check if cached / ready immediately (up to 6s)
  let links = [];
  for (let i = 0; i < 6; i++) {
    const check = await (await fetch(`https://api.real-debrid.com/rest/1.0/torrents/info/${torrentId}`, { headers })).json();
    if (check.status === 'downloaded' && Array.isArray(check.links) && check.links.length > 0) {
      links = check.links;
      break;
    }
    await new Promise((r) => setTimeout(r, 800));
  }
  if (!links.length) throw new Error('Torrent not cached on Real-Debrid');

  const unRes = await fetch('https://api.real-debrid.com/rest/1.0/unrestrict/link', {
    method: 'POST',
    headers: { ...headers, 'Content-Type': 'application/x-www-form-urlencoded' },
    body: `link=${encodeURIComponent(links[0])}`,
  });
  if (!unRes.ok) throw new Error(`Real-Debrid unrestrict ${unRes.status}`);
  const unData = await unRes.json();
  return { downloadUrl: unData.download, filename: unData.filename || target.path || 'video.mp4' };
}

async function resolveViaTorBox(infoHash, reqIdx = null) {
  const key = debridConfig.torboxKey;
  if (!key) return null;
  const headers = { Authorization: `Bearer ${key}` };
  const magnet = `magnet:?xt=urn:btih:${infoHash}`;

  const form = new URLSearchParams({ magnet, allow_zip: 'false' });
  const createRes = await fetch('https://api.torbox.app/v1/api/torrents/createtorrent', {
    method: 'POST',
    headers: { ...headers, 'Content-Type': 'application/x-www-form-urlencoded' },
    body: form.toString(),
  });
  const created = await createRes.json();
  const torrentId = created?.data?.torrent_id;
  if (!torrentId) throw new Error('TorBox createtorrent failed');

  let t = null;
  for (let i = 0; i < 4; i++) {
    const listRes = await fetch(`https://api.torbox.app/v1/api/torrents/mylist?id=${torrentId}&bypass_cache=true`, { headers });
    const listData = await listRes.json();
    t = listData?.data;
    if (t && t.download_present) break;
    await new Promise((r) => setTimeout(r, 500));
  }
  if (!t || !t.download_present) throw new Error('Torrent not cached on TorBox');

  const videoRe = /\.(mp4|m4v|mkv|webm|avi|m2ts|ts)$/i;
  const allFiles = Array.isArray(t.files) ? t.files : [];
  let target = null;
  if (reqIdx !== null && allFiles[reqIdx] && videoRe.test(allFiles[reqIdx].short_name || allFiles[reqIdx].name || '')) {
    target = allFiles[reqIdx];
  }
  if (!target) {
    const files = allFiles.filter((f) => videoRe.test(f.short_name || f.name || ''));
    target = files.sort((a, b) => b.size - a.size)[0] || allFiles[0];
  }
  if (!target) throw new Error('No video file in TorBox');

  const dlRes = await fetch(
    `https://api.torbox.app/v1/api/torrents/requestdl?token=${encodeURIComponent(key)}&torrent_id=${torrentId}&file_id=${target.id}`
  );
  const dlData = await dlRes.json();
  if (!dlData?.data) throw new Error('TorBox requestdl failed');
  return { downloadUrl: dlData.data, filename: target.short_name || target.name || 'video.mp4' };
}

function probeMediaInfo(inputSource) {
  if (!FFPROBE_BIN) return Promise.resolve({ spaIndex: null, duration: 0, audioTracks: [] });
  return new Promise((resolve) => {
    const isUrl = typeof inputSource === 'string';
    const args = isUrl
      ? ['-v', 'quiet', '-analyzeduration', '4000000', '-probesize', '4000000', '-print_format', 'json', '-show_format', '-show_streams', inputSource]
      : ['-v', 'quiet', '-analyzeduration', '4000000', '-probesize', '4000000', '-print_format', 'json', '-show_format', '-show_streams', '-'];
    const fp = spawn(FFPROBE_BIN, args, { stdio: [isUrl ? 'ignore' : 'pipe', 'pipe', 'ignore'] });
    let probeStream = null;
    let out = '';
    const timer = setTimeout(() => {
      if (probeStream) try { probeStream.destroy(); } catch {}
      try { fp.kill('SIGKILL'); } catch {}
      resolve({ spaIndex: null, duration: 0, audioTracks: [] });
    }, 9000);

    fp.stdout.on('data', (c) => { out += c.toString(); });
    fp.on('close', () => {
      clearTimeout(timer);
      if (probeStream) try { probeStream.destroy(); } catch {}
      try {
        const parsed = JSON.parse(out);
        const duration = Math.floor(parseFloat(parsed.format?.duration || '0') || 0);
        const audioStreams = (parsed.streams || []).filter((s) => s.codec_type === 'audio');
        const audioTracks = audioStreams.map((s, pos) => {
          const lang = (s.tags?.language || '').toLowerCase().trim();
          const title = (s.tags?.title || '').trim();
          const isSpaTag = /^(spa|es|esp|lat)/.test(lang) || /espa|spanish|castellano|latino|\bspa\b|\blat\b/i.test(title);
          const isCommentary = /commentary|comentario|audiodesc|description|\bdes\b|\bad\b/i.test(title);
          const ch = s.channels ? `${s.channels}ch` : '';
          const parts = [`Pista ${pos + 1}`];
          if (lang) parts.push(lang.toUpperCase());
          if (title) parts.push(title.slice(0, 26));
          else if (ch) parts.push(ch);
          return {
            index: s.index,
            lang,
            title,
            isSpanish: isSpaTag && !isCommentary,
            label: parts.join(' • '),
          };
        });
        const spa = audioTracks.find((t) => t.isSpanish)
          || audioTracks.find((t) => /^(spa|es|esp|lat)/.test(t.lang) || /espa|spanish|castellano|latino/i.test(t.title));
        const cleanFallback = spa
          || audioTracks.find((t) => t.lang && !/^(rus|ru|ukr|uk)$/.test(t.lang) && !/mvo|dvo|dub|rus/i.test(t.title))
          || null;
        if (spa) {
          console.log(`[Butaca 7] Selected Spanish audio stream index #${spa.index} (${spa.label})`);
        } else if (cleanFallback) {
          console.log(`[Butaca 7] Avoided voiceover track; selected clean audio #${cleanFallback.index} (${cleanFallback.label})`);
        }
        return resolve({ spaIndex: cleanFallback ? cleanFallback.index : null, duration, audioTracks });
      } catch {}
      resolve({ spaIndex: null, duration: 0, audioTracks: [] });
    });
    fp.on('error', () => { clearTimeout(timer); resolve({ spaIndex: null, duration: 0, audioTracks: [] }); });
    if (!isUrl) {
      probeStream = inputSource.createReadStream({ start: 0, end: Math.min(inputSource.length - 1, 2000000) });
      probeStream.pipe(fp.stdin);
    }
  });
}

async function startHlsFromInput(inputSource, filename, seekSec = 0, explicitAudioIdx = null, preProbed = null, sessionId = 'default') {
  const safeSession = sanitizeSessionId(sessionId);
  stopHlsSession(safeSession);
  const hlsDir = getHlsDir(safeSession);
  fs.mkdirSync(hlsDir, { recursive: true });

  const sess = {
    dir: hlsDir,
    ff: null,
    fileStream: null,
    lastSegReq: 0,
    lastAccessAt: Date.now(),
    paused: false,
    ended: false,
    failed: false,
    timer: null,
  };
  hlsSessions.set(safeSession, sess);

  const { spaIndex, duration, audioTracks } = preProbed || await probeMediaInfo(inputSource);
  const validExplicit = explicitAudioIdx !== null && Number.isInteger(explicitAudioIdx)
    && (!audioTracks.length || audioTracks.some((t) => t.index === explicitAudioIdx));
  const chosenAudioIdx = validExplicit ? explicitAudioIdx : spaIndex;
  const selectedAudioIdx = chosenAudioIdx !== null ? chosenAudioIdx : (audioTracks[0]?.index ?? null);

  const playlistPath = path.join(hlsDir, 'playlist.m3u8');
  const isUrl = typeof inputSource === 'string';
  const needsH264 = /x265|hevc|2160|4k|\.avi$/i.test(filename);
  console.log(`[Butaca 7][${safeSession}] Streaming "${filename}" (${needsH264 ? 'H264 transcode' : 'H264 copy'})${chosenAudioIdx !== null ? ` audio=#${chosenAudioIdx}` : ''}${seekSec > 0 ? ` from ${seekSec}s` : ''}`);

  const mapArgs = chosenAudioIdx !== null
    ? ['-map', '0:v:0', '-map', `0:${chosenAudioIdx}`]
    : ['-map', '0:v:0', '-map', '0:a:0?'];

  const videoArgs = needsH264
    ? ['-c:v', 'libx264', '-threads', '0', '-preset', 'ultrafast', '-tune', 'zerolatency', '-crf', '24', '-pix_fmt', 'yuv420p', '-vf', "scale='min(1280,iw)':-2"]
    : ['-c:v', 'copy'];

  const inputFlags = isUrl
    ? ['-reconnect', '1', '-reconnect_streamed', '1', '-reconnect_delay_max', '5', ...(seekSec > 0 ? ['-ss', String(seekSec)] : [])]
    : [];

  const ff = spawn(FFMPEG_BIN, [
    ...inputFlags,
    '-i', isUrl ? inputSource : 'pipe:0',
    ...mapArgs,
    ...videoArgs,
    '-c:a', 'aac',
    '-ac', '2',
    '-b:a', '160k',
    '-f', 'hls',
    '-hls_time', '6',
    '-hls_list_size', '0',
    '-hls_flags', 'append_list+omit_endlist',
    '-hls_segment_filename', path.join(hlsDir, 'seg_%04d.ts'),
    playlistPath,
  ], { stdio: [isUrl ? 'ignore' : 'pipe', 'ignore', 'ignore'] });

  sess.ff = ff;
  if (!isUrl) {
    const fileStream = inputSource.createReadStream();
    sess.fileStream = fileStream;
    fileStream.pipe(ff.stdin);
  }

  if (isUrl) {
    sess.timer = setInterval(() => {
      if (!hlsSessions.has(safeSession) || sess.ff !== ff) return;
      const ahead = getHighestHlsSeg(sess.dir) - sess.lastSegReq;
      if (ahead >= 35 && !sess.paused) {
        try { ff.kill('SIGSTOP'); sess.paused = true; } catch {}
      } else if (ahead < 15 && sess.paused) {
        try { ff.kill('SIGCONT'); sess.paused = false; } catch {}
      }
    }, 500);
  }

  ff.on('close', (code) => {
    if (sess.timer) { clearInterval(sess.timer); sess.timer = null; }
    if (ff._manuallyStopped) return;
    if (code === 0) {
      sess.ended = true;
      try {
        if (fs.existsSync(playlistPath)) {
          const cur = fs.readFileSync(playlistPath, 'utf8');
          if (!cur.includes('#EXT-X-ENDLIST')) fs.appendFileSync(playlistPath, '\n#EXT-X-ENDLIST\n');
        }
      } catch {}
    } else {
      sess.failed = true;
    }
  });
  ff.on('error', () => {
    if (!ff._manuallyStopped) sess.failed = true;
  });

  const start = Date.now();
  await new Promise((resolve, reject) => {
    const check = setInterval(() => {
      if (fs.existsSync(playlistPath)) {
        const content = fs.readFileSync(playlistPath, 'utf8');
        if ((content.match(/\.ts/g) || []).length >= 2) {
          clearInterval(check);
          resolve();
          return;
        }
      }
      if (Date.now() - start > 25000) {
        clearInterval(check);
        reject(new Error('HLS startup timeout'));
      }
    }, 300);
  });

  return {
    url: `/api/hls/${encodeURIComponent(safeSession)}/playlist.m3u8?v=${Date.now()}`,
    duration,
    seekOffset: seekSec,
    audioTracks,
    selectedAudioIdx,
  };
}

const directProxyMap = new Map();
function registerDirectProxy(mediaUrl) {
  const id = Math.random().toString(36).slice(2, 10) + Date.now().toString(36);
  directProxyMap.set(id, { url: mediaUrl, expiresAt: Date.now() + 12 * 3600 * 1000 });
  if (directProxyMap.size > 500) {
    const now = Date.now();
    for (const [k, v] of directProxyMap.entries()) {
      if (v.expiresAt < now) directProxyMap.delete(k);
    }
  }
  return `/api/proxy-mp4?id=${id}`;
}

app.get('/api/proxy-mp4', async (req, res) => {
  const entry = directProxyMap.get(String(req.query.id || ''));
  if (!entry) return res.status(404).end();

  let clientClosed = false;
  let activeController = null;
  let activeNodeStream = null;
  const cleanup = () => {
    clientClosed = true;
    try { activeController?.abort(); } catch {}
    try { activeNodeStream?.destroy(); } catch {}
  };
  req.on('close', cleanup);
  res.on('error', cleanup);

  const rangeMatch = typeof req.headers.range === 'string'
    ? req.headers.range.match(/^bytes=(\d+)-(\d*)$/i)
    : null;
  const initialStart = rangeMatch ? Number(rangeMatch[1]) : 0;
  const requestedEnd = rangeMatch && rangeMatch[2] !== '' ? Number(rangeMatch[2]) : null;
  let bytesSent = 0;
  let expectedBytes = null;
  let headersSent = false;

  try {
    if (req.method === 'HEAD') {
      activeController = new AbortController();
      const headUpstream = await fetch(entry.url, {
        method: 'HEAD',
        headers: req.headers.range ? { Range: req.headers.range } : {},
        signal: activeController.signal,
      });
      if (!headUpstream.ok && headUpstream.status !== 206) {
        return res.status(headUpstream.status).end();
      }
      res.status(headUpstream.status);
      for (const h of ['content-type', 'content-length', 'content-range', 'accept-ranges']) {
        const val = headUpstream.headers.get(h);
        if (val) res.setHeader(h, val);
      }
      if (!res.getHeader('accept-ranges')) res.setHeader('Accept-Ranges', 'bytes');
      return res.end();
    }

    const { Readable } = require('stream');
    for (let attempt = 0; attempt < 5 && !clientClosed; attempt += 1) {
      const nextStart = initialStart + bytesSent;
      const rangeHeader = (rangeMatch || bytesSent > 0)
        ? `bytes=${nextStart}-${requestedEnd !== null ? requestedEnd : ''}`
        : undefined;

      activeController = new AbortController();
      let stallTimer = setTimeout(() => {
        try { activeController?.abort(); } catch {}
      }, 25000);

      let upstream;
      try {
        upstream = await fetch(entry.url, {
          headers: rangeHeader ? { Range: rangeHeader } : {},
          signal: activeController.signal,
        });
      } catch {
        clearTimeout(stallTimer);
        if (clientClosed || headersSent && attempt >= 4) break;
        await new Promise((r) => setTimeout(r, 400));
        continue;
      }

      if (!upstream.ok && upstream.status !== 206) {
        clearTimeout(stallTimer);
        if (!headersSent) return res.status(upstream.status).end();
        break;
      }

      if (!headersSent) {
        headersSent = true;
        res.status(upstream.status);
        for (const h of ['content-type', 'content-length', 'content-range', 'accept-ranges']) {
          const val = upstream.headers.get(h);
          if (val) res.setHeader(h, val);
        }
        if (!res.getHeader('accept-ranges')) res.setHeader('Accept-Ranges', 'bytes');
        const cr = upstream.headers.get('content-range');
        const crMatch = cr && cr.match(/^bytes\s+(\d+)-(\d+)\/(\d+|\*)$/i);
        if (crMatch) {
          expectedBytes = Number(crMatch[2]) - Number(crMatch[1]) + 1;
        } else {
          const cl = Number(upstream.headers.get('content-length') || 0);
          if (cl > 0) expectedBytes = cl;
        }
      }

      if (!upstream.body) {
        clearTimeout(stallTimer);
        break;
      }

      const nodeStream = Readable.fromWeb(upstream.body);
      activeNodeStream = nodeStream;
      nodeStream.on('error', () => {});

      let attemptErrored = false;
      try {
        for await (const chunk of nodeStream) {
          clearTimeout(stallTimer);
          if (clientClosed || res.destroyed) break;
          bytesSent += chunk.length;
          if (!res.write(chunk)) {
            await new Promise((resolve) => {
              if (clientClosed || res.destroyed) return resolve();
              const done = () => {
                res.off('drain', done);
                res.off('close', done);
                resolve();
              };
              res.once('drain', done);
              res.once('close', done);
            });
          }
          if (clientClosed || res.destroyed) break;
          stallTimer = setTimeout(() => {
            try { activeController?.abort(); } catch {}
          }, 25000);
        }
      } catch {
        attemptErrored = true;
      } finally {
        clearTimeout(stallTimer);
        try { nodeStream.destroy(); } catch {}
        if (activeNodeStream === nodeStream) activeNodeStream = null;
      }

      if (clientClosed || res.destroyed) break;
      if (expectedBytes !== null && bytesSent >= expectedBytes) break;
      if (!attemptErrored && expectedBytes === null) break;
      await new Promise((r) => setTimeout(r, 350));
    }

    if (!headersSent && !clientClosed) {
      return res.status(502).end();
    }
    if (!res.writableEnded) res.end();
  } catch {
    if (!headersSent && !res.writableEnded) res.status(502).end();
    else if (!res.writableEnded) res.end();
  }
});

async function prepareHttpStreamResponse(res, mediaUrl, filename, seekSec, reqAudioIdx, sessionId = 'default') {
  const ext = path.extname(filename).toLowerCase();
  const isNativeMp4 = ext === '.mp4' || ext === '.m4v' || ext === '.webm';
  if (!FFMPEG_BIN) {
    return res.json({ mode: 'direct', url: registerDirectProxy(mediaUrl), audioTracks: [], selectedAudioIdx: null });
  }
  if (isNativeMp4 && reqAudioIdx === null) {
    if (!/\b(dual|multi)\b/i.test(filename)) {
      return res.json({ mode: 'direct', url: registerDirectProxy(mediaUrl), duration: 0, audioTracks: [], selectedAudioIdx: null });
    }
    const probed = await probeMediaInfo(mediaUrl);
    const firstAudioIdx = probed.audioTracks[0]?.index ?? null;
    if (probed.audioTracks.length <= 1 || probed.spaIndex === null || probed.spaIndex === firstAudioIdx) {
      return res.json({
        mode: 'direct',
        url: registerDirectProxy(mediaUrl),
        duration: probed.duration,
        audioTracks: probed.audioTracks,
        selectedAudioIdx: firstAudioIdx,
      });
    }
    const hlsInfo = await startHlsFromInput(mediaUrl, filename, seekSec, probed.spaIndex, probed, sessionId);
    return res.json({ mode: 'hls', ...hlsInfo });
  }
  const hlsInfo = await startHlsFromInput(mediaUrl, filename, seekSec, reqAudioIdx, null, sessionId);
  return res.json({ mode: 'hls', ...hlsInfo });
}

app.get('/api/prepare-stream/:infoHash', async (req, res) => {
  const { infoHash } = req.params;
  const reqIdx = req.query.fileIdx !== undefined && req.query.fileIdx !== '' ? Number(req.query.fileIdx) : null;
  const seekSec = req.query.seek ? Math.max(0, Math.floor(Number(req.query.seek))) : 0;
  const reqAudioIdx = req.query.audioIdx !== undefined && req.query.audioIdx !== '' ? Number(req.query.audioIdx) : null;
  const sessionId = sanitizeSessionId(req.query.session || 'default');

  try {
    // 0. If Comet provided a direct TorBox/RD playback URL, follow its 302 redirect straight to CDN
    const directEntry = streamDirectUrlMap.get(infoHash.toLowerCase());
    if (directEntry && hasDebrid() && reqIdx === null) {
      try {
        const headRes = await fetch(directEntry.url, { method: 'HEAD', redirect: 'manual' });
        const cdnUrl = headRes.headers.get('location') || directEntry.url;
        return await prepareHttpStreamResponse(res, cdnUrl, directEntry.filename, seekSec, reqAudioIdx, sessionId);
      } catch (e) {
        console.error('Comet playback redirect failed, falling back:', e.message);
      }
    }

    // 1. Try Real-Debrid or TorBox API directly if configured (instant HTTPS, zero P2P timeouts!)
    if (hasDebrid()) {
      const debridResult = debridConfig.realDebridToken
        ? await resolveViaRealDebrid(infoHash)
        : await resolveViaTorBox(infoHash, reqIdx);
      if (debridResult && debridResult.downloadUrl) {
        return await prepareHttpStreamResponse(res, debridResult.downloadUrl, debridResult.filename, seekSec, reqAudioIdx, sessionId);
      }
    }

    // 2. Fallback to free local P2P via torrent-stream
    const engine = await getOrStartEngine(infoHash);
    const file = pickVideoFile(engine, reqIdx);
    if (!file) {
      return res.status(404).json({ error: 'No video file found in torrent' });
    }

    engine.files.forEach((f) => {
      if (f !== file) f.deselect();
    });
    file.select();

    const ext = path.extname(file.name).toLowerCase();
    const isNativeMp4 = ext === '.mp4' || ext === '.m4v' || ext === '.webm';
    if ((isNativeMp4 && reqAudioIdx === null) || !FFMPEG_BIN) {
      const qs = reqIdx !== null ? `?fileIdx=${reqIdx}` : '';
      return res.json({ mode: 'direct', url: `/api/play-torrent/${encodeURIComponent(infoHash)}${qs}`, audioTracks: [], selectedAudioIdx: null });
    }

    const hlsInfo = await startHlsFromInput(file, file.name, 0, reqAudioIdx, null, sessionId);
    return res.json({ mode: 'hls', ...hlsInfo });
  } catch (err) {
    console.error('Prepare stream error:', err.message);
    return res.status(404).json({ error: err.message });
  }
});

app.get('/api/play-torrent/:infoHash', async (req, res) => {
  const { infoHash } = req.params;
  const reqIdx = req.query.fileIdx !== undefined && req.query.fileIdx !== '' ? Number(req.query.fileIdx) : null;

  try {
    const engine = await getOrStartEngine(infoHash);
    const videoRe = /\.(mp4|m4v|mkv|webm|avi|m2ts|ts)$/i;
    const videoFiles = engine.files.filter((f) => videoRe.test(f.name));
    let file = null;
    if (reqIdx !== null && engine.files[reqIdx] && videoRe.test(engine.files[reqIdx].name)) {
      file = engine.files[reqIdx];
    } else if (videoFiles.length > 0) {
      file = videoFiles.sort((a, b) => b.length - a.length)[0];
    }

    if (!file) {
      return res.status(404).send('No video file found in torrent');
    }

    // Deselect other files so only the video is streamed
    engine.files.forEach((f) => {
      if (f !== file) f.deselect();
    });
    file.select();

    const ext = path.extname(file.name).toLowerCase();
    const isNativeMp4 = ext === '.mp4' || ext === '.m4v' || ext === '.webm';

    // Remux MKV / AVI / M2TS on the fly via ffmpeg (fast, zero video re-encoding) so Safari & all browsers play it
    if (!isNativeMp4 && FFMPEG_BIN) {
      res.writeHead(200, {
        'Content-Type': 'video/mp4',
        'Transfer-Encoding': 'chunked',
      });

      const fileStream = file.createReadStream();
      const ff = spawn(FFMPEG_BIN, [
        '-i', 'pipe:0',
        '-c:v', 'copy',
        '-c:a', 'aac',
        '-ac', '2',
        '-movflags', 'frag_keyframe+empty_moov+default_base_moof',
        '-f', 'mp4',
        'pipe:1',
      ], { stdio: ['pipe', 'pipe', 'ignore'] });

      fileStream.pipe(ff.stdin);
      ff.stdout.pipe(res);

      const cleanup = () => {
        try { fileStream.destroy(); } catch {}
        try { ff.kill('SIGKILL'); } catch {}
      };
      req.on('close', cleanup);
      ff.on('error', cleanup);
      return;
    }

    const total = file.length;
    const mime = ext === '.mkv' ? 'video/x-matroska' : ext === '.webm' ? 'video/webm' : 'video/mp4';

    const range = req.headers.range;
    if (range) {
      const parts = range.replace(/bytes=/, '').split('-');
      const start = parseInt(parts[0], 10);
      const end = parts[1] ? parseInt(parts[1], 10) : total - 1;
      const chunksize = end - start + 1;

      res.writeHead(206, {
        'Content-Range': `bytes ${start}-${end}/${total}`,
        'Accept-Ranges': 'bytes',
        'Content-Length': chunksize,
        'Content-Type': mime,
      });

      const stream = file.createReadStream({ start, end });
      stream.pipe(res);
      req.on('close', () => stream.destroy());
    } else {
      res.writeHead(200, {
        'Content-Length': total,
        'Content-Type': mime,
        'Accept-Ranges': 'bytes',
      });
      const stream = file.createReadStream();
      stream.pipe(res);
      req.on('close', () => stream.destroy());
    }
  } catch (err) {
    console.error('Torrent stream error:', err.message);
    if (!res.headersSent) res.status(500).send('Stream error');
  }
});

app.post('/api/verify-streams', async (req, res) => {
  const candidates = Array.isArray(req.body?.streams) ? req.body.streams.slice(0, 4) : [];
  if (!candidates.length) {
    return res.json({ verified: false, winningStream: null });
  }

  if (hasDebrid()) {
    return res.json({ verified: true, winningStream: candidates[0], debrid: true });
  }

  // If current activeEngine is already one of the candidates, it's already verified!
  if (activeEngine && activeInfoHash) {
    const match = candidates.find((c) => c.infoHash === activeInfoHash);
    if (match) {
      return res.json({ verified: true, winningStream: match });
    }
  }

  stopActiveTorrent();

  const probeEngines = [];
  let settled = false;

  const result = await new Promise((resolve) => {
    const timeout = setTimeout(() => {
      if (settled) return;
      settled = true;
      probeEngines.forEach(({ engine }) => {
        try { engine.destroy(() => cleanTorrentCache(engine._cacheDir)); } catch {}
      });
      resolve({ verified: false, winningStream: null });
    }, 12000);

    candidates.forEach((candidate) => {
      const hash = candidate.infoHash;
      const hashCacheDir = path.join(TORRENT_CACHE_DIR, `${hash}-${Date.now()}`);
      fs.mkdirSync(hashCacheDir, { recursive: true });
      const trackers = [...new Set([...(streamTrackersMap.get(hash) || []), ...DEFAULT_TRACKERS])];
      const magnet = `magnet:?xt=urn:btih:${hash}${trackers.map((t) => `&tr=${encodeURIComponent(t)}`).join('')}`;

      const engine = torrentStream(magnet, {
        tmp: hashCacheDir,
        path: hashCacheDir,
        dht: true,
        trackers,
        verify: false,
      });
      engine._cacheDir = hashCacheDir;
      probeEngines.push({ engine, hash });

      engine.on('ready', () => {
        const file = pickVideoFile(engine, candidate.fileIdx ?? null);
        if (!file) return;

        if (settled) {
          try { engine.destroy(() => cleanTorrentCache(engine._cacheDir)); } catch {}
          return;
        }
        settled = true;
        clearTimeout(timeout);

        // Promote winning engine to activeEngine so Play starts immediately!
        activeEngine = engine;
        activeInfoHash = hash;
        activeEnginePromise = Promise.resolve(engine);

        // Clean up the losing probe engines
        probeEngines.forEach((p) => {
          if (p.engine !== engine) {
            try { p.engine.destroy(() => cleanTorrentCache(p.engine._cacheDir)); } catch {}
          }
        });

        console.log(`[Butaca 7] Verified live stream: ${hash} (${file.name})`);
        resolve({ verified: true, winningStream: candidate });
      });

      engine.on('error', () => {});
    });
  });

  return res.json(result);
});

app.post('/api/stop-torrent', (req, res) => {
  const session = req.query.session ? String(req.query.session) : null;
  stopActiveTorrent(session);
  res.json({ ok: true });
});

app.get('/api/subtitles/:type/:id', async (req, res) => {
  const type = req.params.type === 'series' ? 'series' : 'movie';
  const id = String(req.params.id || '').trim();
  if (!id) return res.json({ subtitles: [] });

  try {
    const r = await fetch(`https://opensubtitles-v3.strem.io/subtitles/${type}/${encodeURIComponent(id)}.json`);
    if (!r.ok) return res.json({ subtitles: [] });
    const data = await r.json();
    const all = Array.isArray(data.subtitles) ? data.subtitles : [];
    const spa = all
      .filter((s) => s.url && /^(spa|es|spl|spn)$/i.test(String(s.lang || '').trim()))
      .sort((a, b) => {
        const aCd = /\bcd\s*[12]\b/i.test(a.subtitleFileName || '') ? 1 : 0;
        const bCd = /\bcd\s*[12]\b/i.test(b.subtitleFileName || '') ? 1 : 0;
        return aCd - bCd;
      })
      .slice(0, 8)
      .map((s, idx) => ({
        id: s.id || String(idx),
        label: `Español ${idx + 1}${s.subtitleFileName ? ` • ${s.subtitleFileName.slice(0, 26)}` : ''}`,
        url: `/api/subtitle-vtt?url=${encodeURIComponent(s.url)}`,
      }));
    return res.json({ subtitles: spa });
  } catch {
    return res.json({ subtitles: [] });
  }
});

app.get('/api/subtitle-vtt', async (req, res) => {
  const rawUrl = String(req.query.url || '').trim();
  if (!rawUrl) return res.status(400).send('Missing url');
  try {
    const parsed = new URL(rawUrl);
    if (parsed.protocol !== 'https:' || (!parsed.hostname.endsWith('.strem.io') && !parsed.hostname.endsWith('.opensubtitles.org'))) {
      return res.status(403).send('Host not allowed');
    }
    const r = await fetch(rawUrl);
    if (!r.ok) return res.status(502).send('Subtitle download failed');
    let text = (await r.text()).replace(/^\uFEFF/, '').replace(/\r\n/g, '\n').replace(/\r/g, '\n');
    const vttBody = text
      .replace(/(\d{2}:\d{2}:\d{2}),(\d{3})\s*-->\s*(\d{2}:\d{2}:\d{2}),(\d{3})/g, '$1.$2 --> $3.$4')
      .replace(/\{\\[^}]+\}/g, '');
    res.setHeader('Content-Type', 'text/vtt; charset=utf-8');
    res.setHeader('Access-Control-Allow-Origin', '*');
    return res.send(`WEBVTT\n\n${vttBody}`);
  } catch {
    return res.status(500).send('Subtitle conversion error');
  }
});

app.get('/api/search', async (req, res) => {
  const q = String(req.query.q || '').trim();
  if (!q) {
    return res.redirect('/api/catalog');
  }

  try {
    const [moviesRes, seriesRes] = await Promise.all([
      fetch(`https://v3-cinemeta.strem.io/catalog/movie/top/search=${encodeURIComponent(q)}.json`),
      fetch(`https://v3-cinemeta.strem.io/catalog/series/top/search=${encodeURIComponent(q)}.json`),
    ]);
    const [moviesData, seriesData] = await Promise.all([moviesRes.json(), seriesRes.json()]);
    const combined = [
      ...(moviesData.metas || []).slice(0, 12).map((m) => mapCinemetaItem({ ...m, type: 'movie' }, 'Película')),
      ...(seriesData.metas || []).slice(0, 8).map((m) => mapCinemetaItem({ ...m, type: 'series' }, 'Serie')),
    ];
    await enrichWithSpanishTitles(combined);
    return res.json({ items: combined });
  } catch {
    return res.json({ items: [] });
  }
});

wss.on('connection', (ws, req) => {
  if (!isRequestAuthenticated(req)) {
    ws.close(4401, 'Unauthorized');
    return;
  }
  const url = new URL(req.url, `http://${req.headers.host}`);
  const roomId = (url.searchParams.get('room') || '').trim().toUpperCase();
  const role = url.searchParams.get('role');

  if (!roomId || (role !== 'tv' && role !== 'remote')) {
    ws.close(1008, 'Missing room or invalid role');
    return;
  }
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });

  if (!rooms.has(roomId)) {
    rooms.set(roomId, { tv: null, remotes: new Set() });
  }
  const room = rooms.get(roomId);

  if (role === 'tv') {
    room.tv = ws;
    broadcastToRemotes(room, { type: 'TV_STATUS', connected: true });
  } else {
    room.remotes.add(ws);
    if (room.tv && room.tv.readyState === 1) {
      room.tv.send(JSON.stringify({ type: 'REMOTE_CONNECTED', count: room.remotes.size }));
      ws.send(JSON.stringify({ type: 'TV_STATUS', connected: true }));
    } else {
      ws.send(JSON.stringify({ type: 'TV_STATUS', connected: false }));
    }
  }

  ws.on('message', (raw) => {
    try {
      const msg = JSON.parse(raw.toString());
      if (role === 'remote' && room.tv && room.tv.readyState === 1) {
        room.tv.send(JSON.stringify(msg));
      } else if (role === 'tv') {
        broadcastToRemotes(room, msg);
      }
    } catch {}
  });

  ws.on('close', () => {
    if (role === 'tv' && room.tv === ws) {
      room.tv = null;
      broadcastToRemotes(room, { type: 'TV_STATUS', connected: false });
    } else if (role === 'remote') {
      room.remotes.delete(ws);
      if (room.tv && room.tv.readyState === 1) {
        room.tv.send(JSON.stringify({ type: 'REMOTE_CONNECTED', count: room.remotes.size }));
      }
    }
    if (!room.tv && room.remotes.size === 0) {
      rooms.delete(roomId);
    }
  });
});

function broadcastToRemotes(room, payload) {
  const data = JSON.stringify(payload);
  for (const client of room.remotes) {
    if (client.readyState === 1) {
      client.send(data);
    }
  }
}

// Keep WebSocket alive across Render/Cloudflare idle timeouts (25s heartbeat)
setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) return ws.terminate();
    ws.isAlive = false;
    try { ws.ping(); } catch {}
  });
}, 25000);

// Live-channel health monitor (runs every 6h, hides broken streams, optionally alerts via Telegram)
const deadLiveChannels = new Set();
let lastLiveHealth = { checkedAt: null, total: 0, okCount: 0, dead: [] };

async function checkAllLiveChannels() {
  try {
    const selfOrigin = useTls ? `https://butaca7.duckdns.org:${PORT}` : `http://127.0.0.1:${PORT}`;
    const cats = ['deportes', 'ciencia', 'noticias', 'cristianas'];
    const allLive = [];
    for (const c of cats) {
      try {
        const r = await fetch(`${selfOrigin}/api/catalog?type=movie&custom=${c}&skip=0`);
        const data = await r.json();
        (data.items || []).filter((x) => x.isLive && x.liveUrl).forEach((x) => allLive.push(x));
      } catch {}
    }
    const newlyDead = [];
    const newlyRecovered = [];
    const stillDead = [];
    for (const ch of allLive) {
      let ok = false;
      try {
        const ctrl = new AbortController();
        const t = setTimeout(() => ctrl.abort(), 6000);
        const resp = await fetch(ch.liveUrl, { method: 'GET', signal: ctrl.signal });
        clearTimeout(t);
        ok = resp.ok;
      } catch {}
      if (!ok) {
        if (!deadLiveChannels.has(ch.id)) newlyDead.push(ch);
        deadLiveChannels.add(ch.id);
        stillDead.push({ id: ch.id, title: ch.titleEs || ch.title, url: ch.liveUrl });
      } else {
        if (deadLiveChannels.has(ch.id)) newlyRecovered.push(ch);
        deadLiveChannels.delete(ch.id);
      }
    }
    lastLiveHealth = {
      checkedAt: new Date().toISOString(),
      total: allLive.length,
      okCount: allLive.length - stillDead.length,
      dead: stillDead,
    };
    const tgToken = process.env.TELEGRAM_BOT_TOKEN;
    const tgChat = process.env.TELEGRAM_CHAT_ID;
    if (newlyDead.length > 0) {
      console.warn('[live-health] Canales caídos:', newlyDead.map((c) => `${c.titleEs || c.title} (${c.liveUrl})`).join(', '));
      if (tgToken && tgChat) {
        const msg = `⚠️ Butaca 7 - Canales En Vivo caídos:\n` + newlyDead.map((c) => `• ${c.titleEs || c.title}`).join('\n');
        fetch(`https://api.telegram.org/bot${tgToken}/sendMessage`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ chat_id: tgChat, text: msg }),
        }).catch(() => {});
      }
    }
    if (newlyRecovered.length > 0) {
      console.log('[live-health] Canales restablecidos:', newlyRecovered.map((c) => c.titleEs || c.title).join(', '));
      if (tgToken && tgChat) {
        const msg = `✅ Butaca 7 - Canales En Vivo restablecidos:\n` + newlyRecovered.map((c) => `• ${c.titleEs || c.title}`).join('\n');
        fetch(`https://api.telegram.org/bot${tgToken}/sendMessage`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ chat_id: tgChat, text: msg }),
        }).catch(() => {});
      }
    }
  } catch {}
}

app.get('/api/live-health', (_req, res) => {
  res.json(lastLiveHealth);
});

async function checkNewCatalogDigest() {
  try {
    if (pruneRecentCatalog()) persistRecentCatalogSoon();
    const now = Date.now();
    const unnotified = Object.values(recentState.recent)
      .filter((entry) => entry && !entry.notified && entry.item && (now - entry.addedAt) <= RECENT_TTL_MS)
      .sort((a, b) => (b.addedAt || 0) - (a.addedAt || 0));

    if (!unnotified.length) return;

    const tgToken = process.env.TELEGRAM_BOT_TOKEN;
    const tgChat = process.env.TELEGRAM_CHAT_ID;
    if (tgToken && tgChat) {
      const lines = unnotified.slice(0, 18).map((entry) => {
        const it = entry.item;
        const icon = it.type === 'series' ? '📺' : '🎬';
        const genreTag = it.genre ? ` — ${it.genre}` : '';
        return `• ${icon} ${it.titleEs || it.title}${it.year ? ` (${it.year})` : ''}${genreTag}`;
      });
      const extra = unnotified.length > 18 ? `\n...y ${unnotified.length - 18} más.` : '';
      const msg = `✨ Nuevos títulos en Butaca 7 (${unnotified.length}) — disponibles 7 días en "Recién añadidas":\n` + lines.join('\n') + extra;
      await fetch(`https://api.telegram.org/bot${tgToken}/sendMessage`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ chat_id: tgChat, text: msg }),
      }).catch(() => {});
    }

    unnotified.forEach((entry) => { entry.notified = true; });
    persistRecentCatalogSoon();
  } catch {}
}

async function checkTorboxRenewalAlert() {
  try {
    const tgToken = process.env.TELEGRAM_BOT_TOKEN;
    const tgChat = process.env.TELEGRAM_CHAT_ID;
    if (!tgToken || !tgChat) return;
    const renewalStr = process.env.TORBOX_RENEWAL_DATE || '2027-12-14';
    const diffDays = Math.ceil((new Date(renewalStr).getTime() - Date.now()) / (24 * 3600 * 1000));
    if ([7, 3, 1, 0].includes(diffDays)) {
      const msg = diffDays === 0
        ? `🚨 Hoy vence tu plan anual de TorBox (${renewalStr}). Renuévalo para evitar cortes.`
        : `⏰ Recordatorio Butaca 7: Faltan ${diffDays} día(s) para renovar TorBox (${renewalStr}).`;
      await fetch(`https://api.telegram.org/bot${tgToken}/sendMessage`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ chat_id: tgChat, text: msg }),
      }).catch(() => {});
    }
  } catch {}
}

server.listen(PORT, () => {
  const proto = useTls ? 'https' : 'http';
  console.log(`Butaca 7 Server running at ${proto}://localhost:${PORT}`);
  console.log(`TV Mode:     ${proto}://localhost:${PORT}/tv`);
  console.log(`Remote Mode: ${proto}://localhost:${PORT}/remote`);

  const tgToken = process.env.TELEGRAM_BOT_TOKEN;
  const tgChat = process.env.TELEGRAM_CHAT_ID;
  if (tgToken && tgChat) {
    fetch(`https://api.telegram.org/bot${tgToken}/sendMessage`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ chat_id: tgChat, text: '🔄 Butaca 7: servidor iniciado/reiniciado en Oracle.' }),
    }).catch(() => {});
  }

  // Background pre-warmer so all 16 categories stay warm 24/7 (<100ms on TV)
  const warmCats = [
    'type=movie&custom=estrenos', 'type=series&custom=estrenos', 'type=movie',
    'type=movie&custom=crimen', 'type=movie&custom=cristianas', 'type=movie&custom=predicas', 'type=series&custom=novelas',
    'type=movie&custom=retro', 'type=series&custom=retro', 'type=series&custom=anime',
    'type=movie&genre=Action', 'type=movie&genre=Crime', 'type=movie&genre=Horror',
    'type=movie&genre=War', 'type=movie&genre=Drama', 'type=movie&genre=Sci-Fi', 'type=movie&genre=Comedy',
    'type=movie&genre=Family', 'type=movie&genre=Mystery', 'type=movie&genre=Adventure', 'type=movie&genre=Music', 'type=movie&genre=Romance', 'type=movie&custom=deportes', 'type=movie&custom=documentales', 'type=movie&custom=ciencia', 'type=movie&custom=noticias',
  ];
  const selfOrigin = useTls ? `https://butaca7.duckdns.org:${PORT}` : `http://127.0.0.1:${PORT}`;
  const warmAll = async () => {
    const warmHeaders = ACCESS_PIN ? { Cookie: `${AUTH_COOKIE_NAME}=${encodeURIComponent(createAuthToken())}` } : {};
    await mapWithConcurrency(warmCats, 3, async (qs) => {
      const p = new URLSearchParams(qs);
      const ck = `${p.get('type') === 'series' ? 'series' : 'movie'}|${p.get('genre') || ''}|${p.get('custom') || ''}|0`;
      const existing = catalogCache.get(ck);
      const needsRefresh = !existing || (existing.expiresAt - Date.now() < 13 * 3600 * 1000);
      if (!needsRefresh) return;
      try { await fetch(`${selfOrigin}/api/catalog?${qs}&skip=0&refresh=1`, { headers: warmHeaders }); } catch {}
    });
    if (!recentState.seeded) {
      recentState.seeded = true;
      persistRecentCatalogSoon();
    } else {
      await checkNewCatalogDigest();
    }
  };
  setTimeout(warmAll, 1500);
  setInterval(warmAll, 12 * 3600 * 1000);
  setTimeout(checkAllLiveChannels, 60 * 1000);
  setInterval(checkAllLiveChannels, 6 * 3600 * 1000);
  setTimeout(checkTorboxRenewalAlert, 120 * 1000);
  setInterval(checkTorboxRenewalAlert, 24 * 3600 * 1000);
});
