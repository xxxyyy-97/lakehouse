-- Единая вода для всех инкрементальных объектов
CREATE TABLE IF NOT EXISTS metric.watermarks
(
    object_name     LowCardinality(String),   -- целевой объект: 'orders_versions', ...
    kafka_partition Int32,
    kafka_offset    Int64,
    updated_at      DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(kafka_offset)
ORDER BY (object_name, kafka_partition);
