-- Phase 3 (EET) staging tables. Same pattern as 01_staging_schema.sql and 03_ier_staging_schema.sql.
-- Column ORDER is the same as the CSV header of 07_iot_streaming_data.csv, because COPY loads by position.
-- Files 03 (delivery) and 04 (warehouse) are NOT loaded again: Phase 2 already holds them in staging.stg_delivery and
-- staging.stg_warehouse_snapshot, and the EET mart reads them from there.
CREATE SCHEMA IF NOT EXISTS staging;

-- IoT sensor readings (file 07): 1 row = 1 sensor reading (warehouse zone logger every 3 h, shipment GPS logger every 30 min)
CREATE TABLE IF NOT EXISTS staging.stg_iot_readings (
    SensorReadingID VARCHAR(40),
    DeviceID VARCHAR(60),
    DeviceType VARCHAR(120),
    AssetType VARCHAR(60),
    ShipmentID VARCHAR(40),
    SSCC18 VARCHAR(40),
    WarehouseID VARCHAR(40),
    StorageZoneID VARCHAR(60),
    EventTimestampUTC TIMESTAMP,
    IngestionTimestampUTC TIMESTAMP,
    EventSequenceNumber INT,
    TemperatureC NUMERIC(8,2),
    RelativeHumidityPct NUMERIC(8,2),
    Latitude NUMERIC(10,4),
    Longitude NUMERIC(10,4),
    DoorOpenFlag VARCHAR(10),
    ShockG NUMERIC(8,3),
    BatteryLevelPct NUMERIC(6,1),
    SignalStrengthDbm INT,
    StorageMinTempC NUMERIC(6,1),
    StorageMaxTempC NUMERIC(6,1),
    MaxHumidityPct NUMERIC(6,1),
    TemperatureBreachFlag VARCHAR(10),
    HumidityBreachFlag VARCHAR(10),
    ThresholdBreachFlag VARCHAR(10),
    AlertSeverity VARCHAR(20),
    ReadingQuality VARCHAR(20),
    DataLatencySeconds INT,
    LateArrivalFlag VARCHAR(10),
    SourceStream VARCHAR(120),
    PRIMARY KEY (SensorReadingID)
);

CREATE INDEX IF NOT EXISTS ix_stg_iot_event ON staging.stg_iot_readings (eventtimestamputc);
CREATE INDEX IF NOT EXISTS ix_stg_iot_device ON staging.stg_iot_readings (deviceid);
CREATE INDEX IF NOT EXISTS ix_stg_iot_shipment ON staging.stg_iot_readings (shipmentid);

-- Streaming metrics: one row per MICRO-BATCH (a slice of a landing file). Feeds the DE 4 streaming dashboard.
--   events_per_sec         = rows loaded / load_seconds                 (stream throughput)
--   avg/p95/max_source_latency_s = DataLatencySeconds of the readings   (event time -> broker ingestion time, from the file)
--   e2e_latency_s          = avg source latency + load_seconds          (event time -> committed in staging, approximate)
--   rows_malformed         = rows rejected by the validation rules
CREATE TABLE IF NOT EXISTS staging.stream_batch_metrics (
    micro_batch_id SERIAL PRIMARY KEY,
    run_ts TIMESTAMP NOT NULL DEFAULT now(),
    source_file VARCHAR(200) NOT NULL,
    micro_batch_no INT NOT NULL,
    rows_received INT NOT NULL,
    rows_loaded INT NOT NULL,
    rows_malformed INT NOT NULL,
    load_seconds NUMERIC(10,4) NOT NULL,
    events_per_sec NUMERIC(14,2),
    avg_source_latency_s NUMERIC(10,2),
    p95_source_latency_s NUMERIC(10,2),
    max_source_latency_s NUMERIC(10,2),
    late_events INT,
    e2e_latency_s NUMERIC(10,2),
    status VARCHAR(20) NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_stream_metrics_run ON staging.stream_batch_metrics (run_ts);
