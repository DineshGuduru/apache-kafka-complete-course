CREATE TABLE IF NOT EXISTS public.orders (
    order_id       VARCHAR(32) PRIMARY KEY,
    customer_email VARCHAR(255) NOT NULL,
    amount         NUMERIC(10, 2) NOT NULL,
    status         VARCHAR(32) NOT NULL,
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Capture full before-and-after row images on UPDATE and DELETE in PostgreSQL WAL
ALTER TABLE public.orders REPLICA IDENTITY FULL;

INSERT INTO public.orders (order_id, customer_email, amount, status)
VALUES
    ('ORD-801', 'alice@example.com', 199.99, 'CREATED'),
    ('ORD-802', 'bob@example.com',   349.50, 'PAID')
ON CONFLICT (order_id) DO NOTHING;
