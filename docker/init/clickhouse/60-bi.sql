CREATE VIEW IF NOT EXISTS bi.v_watermark_metrics AS
SELECT object_name, kafka_partition, kafka_offset, updated_at
FROM metric.watermarks w final;


CREATE VIEW IF NOT EXISTS bi.v_pipeline_metrics AS
SELECT stream, kafka_partition, kafka_offset, batch_ts, lag_fresh, 
rows_cnt, dateDiff('second', batch_ts, now64(3)) AS data_age
FROM metric.pipeline p final;

CREATE VIEW IF NOT EXISTS bi.v_state_metrics AS
SELECT stream, ts, state, cnt, kafka_offset
FROM metric.state; 
