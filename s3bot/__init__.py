"""S3 Uploader: lógica del bot de Delta Chat que sube archivos a S3.

Módulos:
    config    configuración por variables de entorno
    util      tamaños, nombres, content-types y detección de URLs
    download  descargas con protección SSRF, reintentos y rangos
    storage   S3: keys, PUT, verificación, espejos y guardián anti-barrido
    todus     vía oficial de toDus (opcional, todus-sdk)
    youtube   yt-dlp + ffmpeg + cookies
    jobs      hilo con event loop y cola FIFO por usuario
    pipeline  orquesta descarga → subida → respuesta en el chat
    texts     textos del bot (español)
    links     historial de enlaces y enlaces.txt para IDM
"""

__version__ = "2.0.0"
