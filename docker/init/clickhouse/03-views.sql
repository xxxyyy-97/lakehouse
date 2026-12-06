CREATE VIEW IF NOT EXISTS lake.v_orders_hist AS
SELECT *,
    multiIf(op_raw='u','U',op_raw='d','D',op_raw='r','R','I') AS op,
    if(coalesce(is_deleted,'false')='true',1,0) AS deleted,
    fromUnixTimestamp64Milli(coalesce(commit_ts_ms,0)) AS commit_ts,
    fromUnixTimestamp64Milli(coalesce(kafka_ts_ms,0)) AS kafka_ts,
    `_time` s3_ts,
    `_file` s3_file
FROM lake.orders_hist;

CREATE VIEW IF NOT EXISTS lake.v_orders_current AS
SELECT id, customer_id, amount, status, updated_at
FROM (
    SELECT *, row_number() OVER (PARTITION BY id ORDER BY src_lsn DESC NULLS LAST, kafka_offset DESC) AS rn
    FROM lake.v_orders_hist
) WHERE rn = 1 AND op != 'D';
