-- Единая вода для всех инкрементальных объектов
CREATE TABLE IF NOT EXISTS lake.watermarks
(
    object_name     LowCardinality(String),   -- целевой объект: 'orders_versions', ...
    kafka_partition Int32,
    kafka_offset    Int64,
    updated_at      DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (object_name, kafka_partition);
