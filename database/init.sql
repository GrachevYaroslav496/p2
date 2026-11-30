CREATE TABLE IF NOT EXISTS raw_events (
    event_id VARCHAR(100) PRIMARY KEY,
    sensor_id VARCHAR(100) NOT NULL,
    event_time TIMESTAMPTZ NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    temperature NUMERIC(6, 2) NOT NULL,
    payload JSONB
);

-- индекс для поиска событий по времени
CREATE INDEX IF NOT EXISTS idx_raw_events_event_time
ON raw_events(event_time);

-- поиск событий по датчику
CREATE INDEX IF NOT EXISTS idx_raw_events_sensor_id
ON raw_events(sensor_id);
-- для лабы они мб не понадобятся но для красоты сделал


CREATE TABLE IF NOT EXISTS live_metrics (
    sensor_id VARCHAR(100) NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    event_count BIGINT NOT NULL DEFAULT 0,
    avg_temperature NUMERIC(8, 2),
    min_temperature NUMERIC(8, 2),
    max_temperature NUMERIC(8, 2),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    PRIMARY KEY (sensor_id, window_start)
);


CREATE TABLE IF NOT EXISTS daily_reports (
    report_date DATE NOT NULL,
    sensor_id VARCHAR(100) NOT NULL,
    event_count BIGINT NOT NULL,
    avg_temperature NUMERIC(8, 2),
    min_temperature NUMERIC(8, 2),
    max_temperature NUMERIC(8, 2),
    generated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    PRIMARY KEY (report_date, sensor_id)
);
