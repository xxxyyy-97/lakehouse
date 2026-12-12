-- Партиционированные платежи: HASH по user_id, 4 партиции
CREATE TABLE public.payments (
    id          bigint NOT NULL,
    user_id     bigint NOT NULL,
    amount      numeric(12,2) NOT NULL,
    currency    text NOT NULL DEFAULT 'RUB',
    status      text NOT NULL,
    updated_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (id, user_id)
) PARTITION BY HASH (user_id);

CREATE TABLE public.payments_p0 PARTITION OF public.payments FOR VALUES WITH (MODULUS 4, REMAINDER 0);
CREATE TABLE public.payments_p1 PARTITION OF public.payments FOR VALUES WITH (MODULUS 4, REMAINDER 1);
CREATE TABLE public.payments_p2 PARTITION OF public.payments FOR VALUES WITH (MODULUS 4, REMAINDER 2);
CREATE TABLE public.payments_p3 PARTITION OF public.payments FOR VALUES WITH (MODULUS 4, REMAINDER 3);

-- REPLICA IDENTITY на родителе партициями НЕ наследуется — ставим на каждую
ALTER TABLE public.payments    REPLICA IDENTITY FULL;
ALTER TABLE public.payments_p0 REPLICA IDENTITY FULL;
ALTER TABLE public.payments_p1 REPLICA IDENTITY FULL;
ALTER TABLE public.payments_p2 REPLICA IDENTITY FULL;
ALTER TABLE public.payments_p3 REPLICA IDENTITY FULL;

-- Родитель + root-роутинг: без этого Debezium плодит топик на каждую партицию
ALTER PUBLICATION dbz_pub ADD TABLE public.payments;
ALTER PUBLICATION dbz_pub SET (publish_via_partition_root = true);

INSERT INTO public.payments(id, user_id, amount, status)
VALUES
(22, 100, 10.00,  'new'),
(31, 100, 0.50,   'new'),
(56, 200, 100,    'new'),
(58, 200, 158.60, 'new'),
(65, 300, 120.00, 'new'),
(66, 300, 160.00, 'new'),
(72, 400, 140.00, 'new'),
(81, 400, 190.00, 'new');
