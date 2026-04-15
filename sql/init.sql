-- Enable the TimescaleDB extension (what makes this special vs plain Postgres)
CREATE EXTENSION IF NOT EXISTS timescaledb;

-- Stores every sensor reading from every machine
CREATE TABLE IF NOT EXISTS sensor_readings (
    time        TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    machine_id  VARCHAR(20)     NOT NULL,   -- e.g. "machine_01"
    sensor      VARCHAR(20)     NOT NULL,   -- "temperature", "pressure", "vibration"
    value       DOUBLE PRECISION NOT NULL
);

-- This is the TimescaleDB magic: convert the table into a hypertable
-- It auto-partitions data by time, making time-range queries 10-100x faster
-- This is what you explain in Siemens interviews
SELECT create_hypertable('sensor_readings', 'time', if_not_exists => TRUE);

-- Stores anomaly alerts (readings that spiked beyond normal range)
CREATE TABLE IF NOT EXISTS anomaly_alerts (
    time        TIMESTAMPTZ      NOT NULL DEFAULT NOW(),
    machine_id  VARCHAR(20)      NOT NULL,
    sensor      VARCHAR(20)      NOT NULL,
    value       DOUBLE PRECISION NOT NULL,
    mean        DOUBLE PRECISION NOT NULL,  -- rolling average at time of alert
    std_dev     DOUBLE PRECISION NOT NULL,  -- rolling std dev at time of alert
    deviation   DOUBLE PRECISION NOT NULL   -- how many std devs above normal
);

SELECT create_hypertable('anomaly_alerts', 'time', if_not_exists => TRUE);

-- Index for fast per-machine queries in Grafana
CREATE INDEX IF NOT EXISTS idx_readings_machine
    ON sensor_readings (machine_id, time DESC);

CREATE INDEX IF NOT EXISTS idx_alerts_machine
    ON anomaly_alerts (machine_id, time DESC);
