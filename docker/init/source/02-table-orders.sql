CREATE TABLE public.orders (
    id          bigint PRIMARY KEY,
    customer_id bigint NOT NULL,
    amount      numeric(12,2) NOT NULL,
    status      text NOT NULL,
    updated_at  timestamptz NOT NULL DEFAULT now()
);

-- обязательно: иначе в DELETE/UPDATE приедет только PK
ALTER TABLE public.orders REPLICA IDENTITY FULL;

-- publication создаём сами (publication.autocreate.mode=disabled)
CREATE PUBLICATION dbz_pub FOR TABLE public.orders;

INSERT INTO public.orders (id, customer_id, amount, status)
VALUES 
( 1, 100, 500.00, 'new'),
( 2, 100, 500.06, 'new'),
( 3, 200, 500.07, 'new'),
( 4, 200, 500.08, 'new'),
( 5, 300, 500.05, 'new'),
( 6, 300, 500.04, 'new'),
( 7, 444, 500.03, 'new'),
( 8, 555, 500.02, 'new'),
( 9, 666, 500.01, 'new'),
(10, 777, 250.50, 'new');
