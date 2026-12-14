# Butaca 7 en Samsung TV (Tizen OS)

La app instalada en la TV carga directamente `https://butaca7.onrender.com/tv`, por lo que las mejoras del catálogo, reproductor y mando se actualizan solas sin reinstalar.

## Cuándo usar este script
Solo si cambias de televisor Samsung, quieres instalarla en otra TV en casa, o cuando caduque el certificado de desarrollador Samsung (aprox. cada 1 año).

### Pasos rápidos
1. Activa **Developer Mode** en la TV (*Apps → Ajustes de aplicaciones → `1 2 3 4 5`*), pon la IP de tu Mac y reinicia la TV.
2. Si renovaste certificado en **Certificate Manager** (`~/tizen-studio/tools/certificate-manager/certificate-manager.app`), agrega el DUID de la TV al perfil `Butaca7TV`.
3. Ejecuta en Terminal:
   ```bash
   ./tizen-app/reinstall-tv.sh <IP_DE_TU_TV>
   ```
   (Por defecto usa `192.168.0.11` y el perfil `Butaca7TV`).
