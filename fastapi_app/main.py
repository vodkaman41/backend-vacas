import json
import logging
import os
from contextlib import contextmanager
from typing import Any, Generator, List, Optional

import paho.mqtt.client as mqtt
import psycopg2
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("fastapi_app")

PG_HOST = os.environ.get("POSTGRES_HOST", "localhost")
PG_PORT = int(os.environ.get("POSTGRES_PORT", "5432"))
PG_USER = os.environ.get("POSTGRES_USER", "usuario_pg")
PG_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "password_pg")
PG_DB = os.environ.get("POSTGRES_DB", "bovino_metadata")

MQTT_HOST = os.environ.get("MQTT_HOST", "localhost")
MQTT_PORT = int(os.environ.get("MQTT_PORT", "1883"))
MQTT_COMANDOS_PREFIX = os.environ.get("MQTT_TOPIC_COMANDOS_PREFIX", "v1/dispositivos")


@contextmanager
def get_conn() -> Generator[psycopg2.extensions.connection, None, None]:
    conn = psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        user=PG_USER,
        password=PG_PASSWORD,
        dbname=PG_DB,
    )
    try:
        yield conn
    finally:
        conn.close()


app = FastAPI(title="API monitoreo bovino", version="0.1.0")


class ComandoBody(BaseModel):
    accion: str = Field(..., min_length=1, description="Identificador del comando")
    parametros: Optional[dict[str, Any]] = None


def mqtt_publish(topic: str, payload: dict[str, Any]) -> None:
    client = mqtt.Client(client_id="fastapi_comandos")
    try:
        client.connect(MQTT_HOST, MQTT_PORT, keepalive=30)
        body = json.dumps(payload, ensure_ascii=False)
        info = client.publish(topic, body, qos=1)
        info.wait_for_publish(timeout=5)
    finally:
        client.disconnect()


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/dispositivos")
def list_dispositivos() -> List[dict[str, Any]]:
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, animal_id, nombre, last_seen,
                       ultima_telemetria::text AS ultima_telemetria
                FROM dispositivos
                ORDER BY last_seen DESC NULLS LAST
                """
            )
            rows = cur.fetchall()
            cols = [d[0] for d in cur.description]
    return [dict(zip(cols, row)) for row in rows]


@app.get("/dispositivos/{device_id}")
def get_dispositivo(device_id: str) -> dict[str, Any]:
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, animal_id, nombre, last_seen,
                       ultima_telemetria::text AS ultima_telemetria
                FROM dispositivos WHERE id = %s
                """,
                (device_id,),
            )
            row = cur.fetchone()
            if not row:
                raise HTTPException(status_code=404, detail="Dispositivo no encontrado")
            cols = [d[0] for d in cur.description]
    return dict(zip(cols, row))


@app.post("/dispositivos/{device_id}/comando")
def enviar_comando(device_id: str, body: ComandoBody) -> dict[str, str]:
    topic = f"{MQTT_COMANDOS_PREFIX}/{device_id}/comandos"
    payload = {"accion": body.accion}
    if body.parametros is not None:
        payload["parametros"] = body.parametros
    try:
        mqtt_publish(topic, payload)
    except Exception as e:
        log.exception("Fallo publicando comando MQTT")
        raise HTTPException(status_code=502, detail=f"MQTT: {e}") from e
    return {"detail": "comando publicado", "topic": topic}
