import json
import logging
import os
import re
import time
from datetime import datetime, timezone
from typing import Any, Optional
from urllib.parse import urlparse

import paho.mqtt.client as mqtt
import psycopg2
from influxdb_client import InfluxDBClient, Point
from influxdb_client.client.write_api import SYNCHRONOUS

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("stream_processor")

MQTT_HOST = os.environ.get("MQTT_HOST", "localhost")
MQTT_PORT = int(os.environ.get("MQTT_PORT", "1883"))
MQTT_TOPIC = os.environ.get("MQTT_TOPIC_TELEMETRIA", "v1/dispositivos/+/telemetria")

INFLUX_URL = os.environ.get("INFLUX_URL", "http://localhost:8086")
INFLUX_TOKEN = os.environ.get("INFLUX_TOKEN", "")
INFLUX_ORG = os.environ.get("INFLUX_ORG", "mi_org")
INFLUX_BUCKET = os.environ.get("INFLUX_BUCKET", "telemetria_bovina")

PG_HOST = os.environ.get("POSTGRES_HOST", "localhost")
PG_PORT = int(os.environ.get("POSTGRES_PORT", "5432"))
PG_USER = os.environ.get("POSTGRES_USER", "usuario_pg")
PG_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "password_pg")
PG_DB = os.environ.get("POSTGRES_DB", "bovino_metadata")

# Extrae device_id del tópico v1/dispositivos/<id>/telemetria
TOPIC_DEVICE_RE = re.compile(r"^v1/dispositivos/([^/]+)/telemetria$")


def pg_connect():
    return psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        user=PG_USER,
        password=PG_PASSWORD,
        dbname=PG_DB,
    )


def parse_payload(raw: bytes) -> Optional[dict[str, Any]]:
    try:
        return json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as e:
        log.warning("Payload inválido: %s", e)
        return None


def device_id_from_topic(topic: str) -> Optional[str]:
    m = TOPIC_DEVICE_RE.match(topic)
    return m.group(1) if m else None


def write_influx(
    write_api,
    device_id: str,
    payload: dict[str, Any],
    ts: Optional[datetime] = None,
) -> None:
    p = Point("telemetria_bovina").tag("device_id", device_id)

    animal = payload.get("animal_id")
    if animal is not None:
        p = p.tag("animal_id", str(animal))

    numeric_fields = (
        "temperatura",
        "temperature",
        "humedad",
        "humidity",
        "bateria",
        "battery",
        "lat",
        "lon",
        "peso_kg",
    )
    added = False
    for key in numeric_fields:
        if key in payload and payload[key] is not None:
            try:
                p = p.field(key, float(payload[key]))
                added = True
            except (TypeError, ValueError):
                pass

    if not added:
        p = p.field("recibido", 1.0)

    if ts is None:
        ts_ns = payload.get("ts_ns")
        ts_s = payload.get("ts")
        if isinstance(ts_ns, (int, float)):
            ts = datetime.fromtimestamp(ts_ns / 1e9, tz=timezone.utc)
        elif isinstance(ts_s, (int, float)):
            ts = datetime.fromtimestamp(ts_s, tz=timezone.utc)
        else:
            ts = datetime.now(timezone.utc)

    p = p.time(ts)
    write_api.write(bucket=INFLUX_BUCKET, org=INFLUX_ORG, record=p)


def upsert_postgres(device_id: str, payload: dict[str, Any]) -> None:
    animal = payload.get("animal_id")
    conn = pg_connect()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO dispositivos (id, animal_id, last_seen, ultima_telemetria)
                VALUES (%s, %s, NOW(), %s::jsonb)
                ON CONFLICT (id) DO UPDATE SET
                    animal_id = COALESCE(EXCLUDED.animal_id, dispositivos.animal_id),
                    last_seen = NOW(),
                    ultima_telemetria = EXCLUDED.ultima_telemetria
                """,
                (
                    device_id,
                    str(animal) if animal is not None else None,
                    json.dumps(payload),
                ),
            )
        conn.commit()
    finally:
        conn.close()


class Processor:
    def __init__(self) -> None:
        self._influx = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG)
        self._write = self._influx.write_api(write_options=SYNCHRONOUS)

    def on_message(self, _client: mqtt.Client, _userdata: Any, msg: mqtt.MQTTMessage) -> None:
        device_id = device_id_from_topic(msg.topic)
        if not device_id:
            log.warning("Tópico no reconocido: %s", msg.topic)
            return
        payload = parse_payload(msg.payload)
        if not payload:
            return
        try:
            write_influx(self._write, device_id, payload)
            upsert_postgres(device_id, payload)
            log.info("Telemetría OK device=%s", device_id)
        except Exception:
            log.exception("Error procesando mensaje de %s", device_id)


def wait_for_tcp(host: str, port: int, attempts: int = 30, delay: float = 2.0) -> None:
    import socket

    for i in range(attempts):
        try:
            with socket.create_connection((host, port), timeout=3):
                return
        except OSError:
            log.info("Esperando %s:%s (%s/%s)...", host, port, i + 1, attempts)
            time.sleep(delay)
    raise RuntimeError(f"No se pudo conectar a {host}:{port}")


def main() -> None:
    if not INFLUX_TOKEN:
        log.error("INFLUX_TOKEN no definido")
        raise SystemExit(1)

    wait_for_tcp(PG_HOST, PG_PORT)
    wait_for_tcp(MQTT_HOST, MQTT_PORT)
    parsed = urlparse(INFLUX_URL)
    influx_host = parsed.hostname or "influxdb"
    influx_port = parsed.port or 8086
    wait_for_tcp(influx_host, influx_port)

    proc = Processor()
    client = mqtt.Client(client_id="stream_processor")

    def on_connect(client: mqtt.Client, _userdata: Any, _flags: Any, rc: int) -> None:
        if rc == 0:
            client.subscribe(MQTT_TOPIC)
            log.info("MQTT conectado; suscrito a %s", MQTT_TOPIC)
        else:
            log.error("MQTT connect failed rc=%s", rc)

    client.on_connect = on_connect
    client.on_message = proc.on_message

    while True:
        try:
            client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
            client.loop_forever()
        except Exception:
            log.exception("MQTT desconectado; reintento en 5s")
            time.sleep(5)


if __name__ == "__main__":
    main()
