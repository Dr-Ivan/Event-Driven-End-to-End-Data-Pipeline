WITH per_key AS
(
    SELECT
        _topic,
        _partition,
        _offset,
        countIf(layer = 'raw') AS raw_hits,
        countIf(layer = 'clean') AS clean_hits,
        countIf(layer = 'error') AS error_hits
    FROM
    (
        SELECT _topic, _partition, _offset, 'raw' AS layer
        FROM staging.nk_well_raw
        UNION ALL
        SELECT _topic, _partition, _offset, 'clean' AS layer
        FROM storage.nk_well_clean
        UNION ALL
        SELECT _topic, _partition, _offset, 'error' AS layer
        FROM staging.nk_well_errors
    )
    GROUP BY _topic, _partition, _offset
),
totals AS
(
    SELECT
        sum(raw_hits) AS raw_rows,
        countIf(raw_hits > 0) AS raw_messages,
        sum(clean_hits) AS clean_rows,
        sum(error_hits) AS error_rows,
        countIf(raw_hits = 0 OR clean_hits + error_hits != 1) AS unmatched_keys
    FROM per_key
),
mart AS
(
    SELECT count() AS daily_groups, sum(hourly_count) AS daily_hours,
           uniqExact(well_id) AS wells
    FROM data_marts.nk_well_daily_view
)
SELECT
    raw_rows,
    raw_messages,
    clean_rows,
    error_rows,
    unmatched_keys,
    daily_groups,
    daily_hours,
    wells
FROM totals CROSS JOIN mart;
