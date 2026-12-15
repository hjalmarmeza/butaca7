#!/usr/bin/env bash
set -euo pipefail

RAW_TARGET="${1:-linares}"
case "$RAW_TARGET" in
  linares|calle-linares|"TV Samsung calle linares")
    TV_IP="192.168.0.11"
    TV_LABEL="TV Samsung calle linares ($TV_IP)"
    ;;
  *)
    TV_IP="$RAW_TARGET"
    TV_LABEL="$TV_IP"
    ;;
esac
PROFILE="${2:-Butaca7TV}"
TIZEN_BIN="$HOME/tizen-studio/tools/ide/bin/tizen"
SDB_BIN="$HOME/tizen-studio/tools/sdb"
APP_DIR="$(cd "$(dirname "$0")" && pwd)"
OUT_DIR="/tmp/butaca7-wgt"

echo "Conectando a $TV_LABEL..."
"$SDB_BIN" disconnect "$TV_IP" >/dev/null 2>&1 || true
"$SDB_BIN" connect "$TV_IP"
TARGET="$("$SDB_BIN" devices | awk -v ip="$TV_IP:26101" '$1==ip && $2=="device" {print $3; exit}')"
if [ -z "$TARGET" ]; then
  echo "No se detectó la TV en $TV_IP:26101 (verifica que Developer Mode esté ON)."
  exit 1
fi

rm -rf "$OUT_DIR" && mkdir -p "$OUT_DIR"
"$TIZEN_BIN" package -t wgt -s "$PROFILE" -o "$OUT_DIR" -- "$APP_DIR"
rm -f "$APP_DIR/author-signature.xml" "$APP_DIR/signature1.xml" "$APP_DIR/.manifest.tmp" "$APP_DIR/.delta.lst"

echo "Instalando Butaca7 en $TARGET..."
"$TIZEN_BIN" install -n Butaca7.wgt -t "$TARGET" -- "$OUT_DIR"
"$TIZEN_BIN" run -p butaca7tv0.Butaca7 -t "$TARGET"
echo "¡Listo! Butaca7 actualizado y ejecutándose en $TARGET."
