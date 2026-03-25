# Backend de monitoreo bovino (Docker)

Stack para el flujo **collar / gateway → MQTT → procesamiento → InfluxDB + PostgreSQL → API REST**, alineado con una arquitectura de campo (LoRa) + estación base (WiFi/MQTT) + nube (VPS).

## Arquitectura lógica

| Dirección | Flujo |
|-----------|--------|
| **Uplink** | Telemetría publicada en MQTT → *Stream Processor* escribe series en **InfluxDB** y estado actual en **PostgreSQL**. |
| **Downlink** | Cliente (app o pruebas) llama a **FastAPI** → publicación MQTT de comandos hacia el gateway/dispositivos. |

Servicios en `docker-compose.yml`:

| Servicio | Imagen / build | Puerto host | Función |
|----------|----------------|-------------|---------|
| `mosquitto` | `eclipse-mosquitto:2` | 1883 (MQTT), 9001 (WebSockets) | Broker MQTT |
| `influxdb` | `influxdb:2.7-alpine` | 8086 | Series temporales |
| `postgres` | `postgres:15-alpine` | (solo red interna) | Metadatos y último estado |
| `stream_processor` | `./stream_processor` | — | Suscripción MQTT + escritura Influx/Postgres |
| `fastapi_api` | `./fastapi_app` | 8000 | API REST + publicación de comandos MQTT |

Red Docker: `bovino_net` (bridge). Datos persistentes: volúmenes `influxdb_data`, `postgres_data`, `mosquitto_data`, `mosquitto_log`.

## Estructura del repositorio

```
proyecto/
├── docker-compose.yml
├── README.md
├── mosquitto/config/mosquitto.conf
├── postgres/init/01_schema.sql
├── stream_processor/
│   ├── Dockerfile
│   ├── main.py
│   └── requirements.txt
└── fastapi_app/
    ├── Dockerfile
    ├── main.py
    └── requirements.txt
```

## Requisitos

- Docker y Docker Compose (`docker-compose` o `docker compose`, según tu instalación).

## Puesta en marcha

Desde la raíz del proyecto:

```bash
docker-compose up -d
```

- Documentación interactiva de la API: [http://127.0.0.1:8000/docs](http://127.0.0.1:8000/docs)
- InfluxDB UI: [http://127.0.0.1:8086](http://127.0.0.1:8086)

Parar contenedores:

```bash
docker-compose down
```

## Variables de entorno relevantes

Los secretos del ejemplo están **en texto plano solo para desarrollo**. En producción usa variables externas o un fichero `.env` no versionado y rota contraseñas y tokens.

| Ámbito | Variables (resumen) |
|--------|---------------------|
| InfluxDB (init) | `DOCKER_INFLUXDB_INIT_*`: usuario, contraseña, org `mi_org`, bucket `telemetria_bovina`, token admin |
| Stream processor | `MQTT_*`, `INFLUX_*`, `POSTGRES_*` (debe coincidir el token con el de InfluxDB) |
| FastAPI | `POSTGRES_*`, `MQTT_HOST`, `MQTT_PORT`, `MQTT_TOPIC_COMANDOS_PREFIX` |

## MQTT: tópicos y contratos

### Uplink (telemetría)

- **Suscripción del stream processor:** `v1/dispositivos/+/telemetria` (configurable con `MQTT_TOPIC_TELEMETRIA`).
- **Publicación:** `v1/dispositivos/<device_id>/telemetria` con cuerpo **JSON**.

El `device_id` se toma del segmento del tópico (no hace falta repetirlo dentro del JSON para identificar el dispositivo).

Campos numéricos que el procesador intenta mapear a Influx (nombres alternativos entre paréntesis): `temperatura` (`temperature`), `humedad` (`humidity`), `bateria` (`battery`), `lat`, `lon`, `peso_kg`. Opcional: `animal_id`. Tiempo: `ts` (segundos UNIX) o `ts_ns`. Si no hay ningún campo numérico reconocible, se escribe un campo auxiliar `recibido=1` para mantener un punto válido en Influx.

- **InfluxDB:** medición `telemetria_bovina`, etiquetas `device_id` y opcionalmente `animal_id`.
- **PostgreSQL:** tabla `dispositivos` — upsert por `id` con `ultima_telemetria` (JSON) y `last_seen`.

### Downlink (comandos)

- **Publicación desde FastAPI:** `v1/dispositivos/<device_id>/comandos` (prefijo configurable con `MQTT_TOPIC_COMANDOS_PREFIX`).
- **Cuerpo JSON:** `{"accion": "<string>", "parametros": { ... opcional ... }}`.

## API REST (FastAPI)

| Método | Ruta | Descripción |
|--------|------|-------------|
| `GET` | `/health` | Comprobación de vida |
| `GET` | `/dispositivos` | Lista dispositivos vistos en Postgres |
| `GET` | `/dispositivos/{device_id}` | Detalle de un dispositivo |
| `POST` | `/dispositivos/{device_id}/comando` | Publica comando MQTT (downlink) |

**Nota:** la API consulta **solo PostgreSQL** para listados; las series históricas están en **InfluxDB** (UI o consultas Flux/API de Influx).

## PostgreSQL

Base `bovino_metadata`, esquema inicial en `postgres/init/01_schema.sql`:

- Tabla `dispositivos`: `id`, `animal_id`, `nombre`, `last_seen`, `ultima_telemetria` (JSONB).

## Pruebas desde escritorio (sin hardware)

Simulas el **gateway** publicando al broker local.

Ejemplo usando el cliente dentro del contenedor Mosquitto:

```bash
docker exec mosquitto_broker mosquitto_pub -h localhost \
  -t 'v1/dispositivos/MI-DISPOSITIVO/telemetria' \
  -m '{"animal_id":"A1","temperatura":38.5,"bateria":3.7}'
```

Luego comprueba: `curl -s http://127.0.0.1:8000/dispositivos` y los logs de `stream_processor` con `docker logs stream_processor`.

Para ver **comandos** salientes, suscríbete con `mosquitto_sub` al tópico `v1/dispositivos/MI-DISPOSITIVO/comandos` y lanza un `POST` desde `/docs` o `curl`.

## Solución de problemas breve

- **Stream processor reiniciando:** revisar que Influx tenga el mismo `INFLUX_TOKEN` que el definido en el init de InfluxDB y que Postgres acepte conexiones (misma red Docker).
- **Postgres sin tablas:** el script `init` solo se aplica en el **primer arranque** con volumen vacío; si borraste el volumen, vuelve a crearse al levantar.
- **Mosquitto:** configuración en `mosquitto/config/mosquitto.conf`; en desarrollo permite anónimos — **no** uses eso en producción sin usuarios y TLS.
