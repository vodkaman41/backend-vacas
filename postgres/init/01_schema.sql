-- Metadatos y último estado por dispositivo (complementa series en InfluxDB)
CREATE TABLE IF NOT EXISTS dispositivos (
    id VARCHAR(128) PRIMARY KEY,
    animal_id VARCHAR(128),
    nombre TEXT,
    last_seen TIMESTAMPTZ DEFAULT NOW(),
    ultima_telemetria JSONB
);

CREATE INDEX IF NOT EXISTS idx_dispositivos_animal ON dispositivos (animal_id);
