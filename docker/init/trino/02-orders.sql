CREATE TABLE IF NOT EXISTS iceberg.demo.orders (
    order_id   BIGINT,
    customer   VARCHAR,
    order_date DATE,
    amount     DOUBLE
)
WITH (format = 'PARQUET');

INSERT INTO iceberg.demo.orders
SELECT * FROM (
    VALUES
        (1, 'alice', DATE '2026-11-22', 100.5),
        (2, 'bob',   DATE '2026-11-22', 55.0)
) AS t(order_id, customer, order_date, amount)
WHERE NOT EXISTS (SELECT 1 FROM iceberg.demo.orders LIMIT 1);
