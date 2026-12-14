CREATE DATABASE IF NOT EXISTS staging;

CREATE TABLE IF NOT EXISTS staging.nk_well_raw
(
    well_id Nullable(String),
    well_type Nullable(String),
    `timestamp` Nullable(String),
    parameter Nullable(String),
    value Nullable(String),
    unit Nullable(String),
    n_obs Nullable(String),
    flag Nullable(String),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY (record_inserted_at, _partition, _offset)
TTL toDateTime(record_inserted_at) + INTERVAL 30 DAY DELETE;

CREATE TABLE IF NOT EXISTS staging.nk_well_queue
(
    well_id Nullable(String),
    well_type Nullable(String),
    `timestamp` Nullable(String),
    parameter Nullable(String),
    value Nullable(String),
    unit Nullable(String),
    n_obs Nullable(String),
    flag Nullable(String)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'nk_well_stream',
    kafka_group_name = 'clickhouse_nk_well_group',
    kafka_format = 'JSONEachRow',
    kafka_handle_error_mode = 'stream';

DROP VIEW IF EXISTS staging.mv_nk_well_kafka;

CREATE MATERIALIZED VIEW staging.mv_nk_well_kafka
TO staging.nk_well_raw
(
    well_id Nullable(String),
    well_type Nullable(String),
    `timestamp` Nullable(String),
    parameter Nullable(String),
    value Nullable(String),
    unit Nullable(String),
    n_obs Nullable(String),
    flag Nullable(String),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    record_inserted_at DateTime64(3, 'Europe/Moscow'),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String)
)
AS SELECT
    q.well_id AS well_id,
    q.well_type AS well_type,
    q.`timestamp` AS `timestamp`,
    q.parameter AS parameter,
    q.value AS value,
    q.unit AS unit,
    q.n_obs AS n_obs,
    q.flag AS flag,
    toTimeZone(q._timestamp_ms, 'Europe/Moscow') AS _message_timestamp,
    now64(3, 'Europe/Moscow') AS record_inserted_at,
    q._topic AS _topic,
    q._partition AS _partition,
    q._offset AS _offset,
    nullIf(q._error, '') AS _error,
    if(q._error = '', NULL, q._raw_message) AS _raw_message
FROM staging.nk_well_queue AS q;

























CREATE DATABASE IF NOT EXISTS storage;

CREATE TABLE IF NOT EXISTS staging.nk_well_errors
(
    well_id Nullable(String),
    well_type Nullable(String),
    `timestamp` Nullable(String),
    parameter Nullable(String),
    value Nullable(String),
    unit Nullable(String),
    n_obs Nullable(String),
    flag Nullable(String),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    etl_batch_id UUID,
    error_reason LowCardinality(String),
    INDEX by_error_reason error_reason TYPE set(32) GRANULARITY 1
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(raw_record_inserted_at)
ORDER BY (raw_record_inserted_at, _topic, _partition, _offset);

CREATE TABLE IF NOT EXISTS storage.nk_well_clean
(
    well_id LowCardinality(String),
    well_type LowCardinality(String),
    event_time DateTime('UTC'),
    parameter LowCardinality(String),
    value Float64,
    unit LowCardinality(String),
    n_obs UInt16,
    flag LowCardinality(Nullable(String)),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    etl_batch_id UUID,
    INDEX by_parameter parameter TYPE set(8) GRANULARITY 1,
    INDEX by_raw_inserted_at raw_record_inserted_at TYPE minmax GRANULARITY 1,
    PROJECTION by_parameter_time
    (
        SELECT *
        ORDER BY (parameter, event_time, well_id)
    )
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (well_id, parameter, event_time);































CREATE OR REPLACE VIEW staging.nk_well_classified_view
(
    well_id Nullable(String),
    well_type Nullable(String),
    `timestamp` Nullable(String),
    parameter Nullable(String),
    value Nullable(String),
    unit Nullable(String),
    n_obs Nullable(String),
    flag Nullable(String),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    record_inserted_at DateTime64(3, 'Europe/Moscow'),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String),
    parsed_event_time Nullable(DateTime('UTC')),
    parsed_value Nullable(Float64),
    parsed_n_obs Nullable(UInt32),
    error_reason Nullable(String)
)
AS
WITH
    ifNull(well_id, '') AS well_code,
    ifNull(well_type, '') AS well_type_text,
    ifNull(`timestamp`, '') AS timestamp_text,
    ifNull(parameter, '') AS parameter_code,
    ifNull(unit, '') AS unit_text,
    ifNull(n_obs, '') AS n_obs_text,
    ifNull(flag, '') AS flag_text,
    multiIf(
        well_code IN ('NK-75', 'NK-76', 'NK-83'), 'fountain',
        well_code IN ('NK-7', 'NK-68', 'NK-77', 'NK-82', 'NK-86', 'NK-91', 'NK-93'), 'sucker_rod_pump',
        ''
    ) AS expected_well_type,
    multiIf(
        parameter_code = 'SPM', 'strokes/min',
        parameter_code = 'dynamometer_area', 'unitless',
        parameter_code IN ('max_rod_weight', 'min_rod_weight'), 'kg',
        parameter_code = 'pump_fillage', '%',
        parameter_code IN ('casing_pressure', 'line_pressure', 'tubing_pressure'), 'atm',
        ''
    ) AS expected_unit,
    toDateTimeOrNull(timestamp_text, 'UTC') AS parsed_event_time,
    toFloat64OrNull(ifNull(value, '')) AS parsed_value,
    toUInt32OrNull(n_obs_text) AS parsed_n_obs
SELECT
    well_id,
    well_type,
    `timestamp`,
    parameter,
    value,
    unit,
    n_obs,
    flag,
    _message_timestamp,
    record_inserted_at,
    _topic,
    _partition,
    _offset,
    _error,
    _raw_message,
    parsed_event_time,
    parsed_value,
    parsed_n_obs,
    multiIf(
        _error IS NOT NULL, 'kafka_json_parse_error',
        expected_well_type = '', 'unknown_well_id',
        well_type_text != expected_well_type, 'invalid_well_type',
        expected_unit = '', 'unknown_parameter',
        (expected_well_type = 'fountain' AND expected_unit != 'atm')
            OR (expected_well_type = 'sucker_rod_pump' AND expected_unit = 'atm')
            OR (well_code = 'NK-76' AND parameter_code = 'casing_pressure'), 'invalid_well_parameter',
        unit_text != expected_unit, 'invalid_unit',
        NOT ifNull(formatDateTime(parsed_event_time, '%Y-%m-%d %H:00:00', 'UTC') = timestamp_text, 0), 'invalid_timestamp',
        NOT match(n_obs_text, '^[0-9]{1,5}$')
            OR NOT ifNull(parsed_n_obs BETWEEN 1 AND 65535, 0), 'invalid_n_obs',
        NOT ifNull(isFinite(parsed_value), 0), 'invalid_value',
        flag_text != ''
            AND NOT arrayAll(
                code -> has(['spm_outlier', 'area_negative', 'area_extreme', 'weight_overflow'], code),
                splitByChar(';', flag_text)
            ), 'unknown_quality_flag',
        flag_text != '', 'source_quality_flag',
        ifNull(parsed_value < 0 OR (parameter_code = 'pump_fillage' AND parsed_value > 100), 0), 'value_out_of_range',
        CAST(NULL, 'Nullable(String)')
    ) AS error_reason
FROM staging.nk_well_raw;

CREATE OR REPLACE VIEW staging.nk_well_valid_view
(
    well_id String,
    well_type String,
    event_time DateTime('UTC'),
    parameter String,
    value Float64,
    unit String,
    n_obs UInt16,
    flag Nullable(String),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow')
)
AS
SELECT
    assumeNotNull(c.well_id) AS well_id,
    assumeNotNull(c.well_type) AS well_type,
    assumeNotNull(c.parsed_event_time) AS event_time,
    assumeNotNull(c.parameter) AS parameter,
    assumeNotNull(c.parsed_value) AS value,
    assumeNotNull(c.unit) AS unit,
    toUInt16(assumeNotNull(c.parsed_n_obs)) AS n_obs,
    nullIf(c.flag, '') AS flag,
    c._message_timestamp,
    c._topic,
    c._partition,
    c._offset,
    c.record_inserted_at AS raw_record_inserted_at
FROM staging.nk_well_classified_view AS c
WHERE c.record_inserted_at > {inserted_at_start:DateTime64(3, 'Europe/Moscow')}
  AND c.record_inserted_at <= {inserted_at_end:DateTime64(3, 'Europe/Moscow')}
  AND c.error_reason IS NULL;

CREATE OR REPLACE VIEW staging.nk_well_errors_view
(
    well_id Nullable(String),
    well_type Nullable(String),
    `timestamp` Nullable(String),
    parameter Nullable(String),
    value Nullable(String),
    unit Nullable(String),
    n_obs Nullable(String),
    flag Nullable(String),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    error_reason String
)
AS
SELECT
    c.well_id,
    c.well_type,
    c.`timestamp`,
    c.parameter,
    c.value,
    c.unit,
    c.n_obs,
    c.flag,
    c._message_timestamp,
    c._topic,
    c._partition,
    c._offset,
    c._error,
    c._raw_message,
    c.record_inserted_at AS raw_record_inserted_at,
    assumeNotNull(c.error_reason) AS error_reason
FROM staging.nk_well_classified_view AS c
WHERE c.record_inserted_at > {inserted_at_start:DateTime64(3, 'Europe/Moscow')}
  AND c.record_inserted_at <= {inserted_at_end:DateTime64(3, 'Europe/Moscow')}
  AND c.error_reason IS NOT NULL;
































CREATE DATABASE IF NOT EXISTS data_marts;

CREATE TABLE IF NOT EXISTS data_marts.nk_well_daily
(
    day Date,
    well_id LowCardinality(String),
    well_type LowCardinality(String),
    parameter LowCardinality(String),
    unit LowCardinality(String),
    hourly_count_state AggregateFunction(count),
    raw_observations_state AggregateFunction(sum, UInt64),
    avg_value_state AggregateFunction(avg, Float64),
    min_value_state AggregateFunction(min, Float64),
    max_value_state AggregateFunction(max, Float64),
    p95_value_state AggregateFunction(quantileTDigest(0.95), Float64)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(day)
ORDER BY (day, well_id, well_type, parameter, unit);

DROP VIEW IF EXISTS data_marts.mv_nk_well_daily;

CREATE MATERIALIZED VIEW data_marts.mv_nk_well_daily
TO data_marts.nk_well_daily
(
    day Date,
    well_id LowCardinality(String),
    well_type LowCardinality(String),
    parameter LowCardinality(String),
    unit LowCardinality(String),
    hourly_count_state AggregateFunction(count),
    raw_observations_state AggregateFunction(sum, UInt64),
    avg_value_state AggregateFunction(avg, Float64),
    min_value_state AggregateFunction(min, Float64),
    max_value_state AggregateFunction(max, Float64),
    p95_value_state AggregateFunction(quantileTDigest(0.95), Float64)
)
AS SELECT
    toDate(event_time) AS day,
    well_id,
    well_type,
    parameter,
    unit,
    countState() AS hourly_count_state,
    sumState(toUInt64(n_obs)) AS raw_observations_state,
    avgState(value) AS avg_value_state,
    minState(value) AS min_value_state,
    maxState(value) AS max_value_state,
    quantileTDigestState(0.95)(value) AS p95_value_state
FROM storage.nk_well_clean
GROUP BY day, well_id, well_type, parameter, unit;

CREATE OR REPLACE VIEW data_marts.nk_well_daily_view
(
    day Date,
    well_id LowCardinality(String),
    well_type LowCardinality(String),
    parameter LowCardinality(String),
    unit LowCardinality(String),
    hourly_count UInt64,
    raw_observations UInt64,
    avg_value Float64,
    min_value Float64,
    max_value Float64,
    p95_value Float32
)
AS
SELECT
    day,
    well_id,
    well_type,
    parameter,
    unit,
    countMerge(hourly_count_state) AS hourly_count,
    sumMerge(raw_observations_state) AS raw_observations,
    avgMerge(avg_value_state) AS avg_value,
    minMerge(min_value_state) AS min_value,
    maxMerge(max_value_state) AS max_value,
    quantileTDigestMerge(0.95)(p95_value_state) AS p95_value
FROM data_marts.nk_well_daily
GROUP BY day, well_id, well_type, parameter, unit;




























CREATE TABLE IF NOT EXISTS storage.nk_well_etl_batches
(
    batch_id UUID,
    inserted_at_start DateTime64(3, 'Europe/Moscow'),
    inserted_at_end DateTime64(3, 'Europe/Moscow'),
    expected_rows UInt64,
    state Enum8('opened' = 1, 'completed' = 2),
    recorded_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow')
)
ENGINE = MergeTree
ORDER BY (batch_id, state);
