# S3 Uploader

Bot de Delta Chat / ArcaneChat que sube archivos (adjuntos o descargados de una URL HTTP(S)) a S3 o toDus y devuelve el enlace. No descarga ni sube videos de YouTube.

Este repositorio ejecuta el bot en **GitHub Actions** con `.github/workflows/s3uploader.yml`.

## 1. Secretos y variables

En GitHub: **Settings → Secrets and variables → Actions**

Secretos (obligatorios):
- `S3_EMAIL`: correo de la cuenta Delta Chat del bot. Se usa como `DC_ADDR`.
- `S3_PASSWORD`: contraseña de esa cuenta. Se usa como `DC_PASSWORD`.

Variables (opcionales, pestaña **Variables**):
- `ALLOWED_DC_ADDRS`: correos que pueden usar el bot, separados por coma. Vacía = cualquiera.
- `ADMIN_DC_ADDRS`: administradores adicionales, separados por coma.

Usa un correo dedicado al bot, no tu correo personal.

## 2. Primera ejecución

1. Ve a **Actions → S3 Uploader → Run workflow**.
2. Revisa los pasos "Inicializar cuenta" y "Ejecutar el bot".

Después de la primera ejecución, la cuenta queda guardada en la caché (`.state/`) y las siguientes ejecuciones la reutilizan.

## 3. Cómo funciona

- Se ejecuta con `push` a `main`, cada 6 horas (`cron`) o a mano.
- Cada ejecución mantiene el bot activo 330 minutos y luego lo cierra de forma limpia guardando el estado.
- Entre ejecuciones hay un hueco de unos 30 minutos. Los mensajes que lleguen en ese tiempo se procesan al volver a arrancar.
- El enlace de invitación solo se imprime si lanzas el workflow a mano con `show_link` marcado. Cualquiera que pueda leer los logs puede usarlo. Si el repositorio es público, borra ese run después.

## 4. Configuración

`.env.example` documenta todas las variables que lee el bot (S3, descargas, límites, toDus). Para cambiar una, añádela al bloque `env:` del workflow.

## 5. Limitaciones

- **Minutos de Actions:** el bot consume unas 22 horas de Actions al día. En repositorios privados, la cuota gratuita se agota rápido.
- **Subidas públicas:** por defecto sube a `s3.todus.cu`, un bucket público. Cualquier archivo que reciba el bot queda accesible con su enlace. Restringe el uso con `ALLOWED_DC_ADDRS`.
- **Login de toDus:** el login oficial se hace por chat con `/toduslogin` y un código SMS. Requiere que un administrador esté chateando con el bot durante la ejecución.

## Licencia

MIT. Ver `LICENSE`.
