-- Seed tables used by Evento Cookbook Chapters 5 & 6 (Data Sources & Multi-Protocol)
-- Evento server automatically initializes its own `runs` and `metrics` tables on startup.

CREATE TABLE IF NOT EXISTS cookbook_customers (
    id INTEGER PRIMARY KEY,
    customer_code TEXT NOT NULL,
    email TEXT NOT NULL,
    tier TEXT NOT NULL,
    credit_limit DOUBLE PRECISION NOT NULL,
    is_active BOOLEAN NOT NULL,
    metadata JSONB NOT NULL,
    api_secret TEXT NOT NULL
);

INSERT INTO cookbook_customers (id, customer_code, email, tier, credit_limit, is_active, metadata, api_secret) VALUES
    (1001, 'C-0001', 'ada@acme.test',     'gold',     2500.50, true,  '{"segment":"enterprise","region":"us-east"}'::jsonb, 'pg-sec-1001'),
    (1002, 'C-0002', 'bob@globex.test',   'silver',   1200.00, true,  '{"segment":"midmarket","region":"eu-west"}'::jsonb,  'pg-sec-1002'),
    (1003, 'C-0003', 'cara@initech.test', 'platinum', 5000.75, true,  '{"segment":"enterprise","region":"us-west"}'::jsonb, 'pg-sec-1003'),
    (1004, 'C-0004', 'dan@umbrella.test', 'gold',     3100.25, false, '{"segment":"partner","region":"ap-south"}'::jsonb,   'pg-sec-1004')
ON CONFLICT (id) DO NOTHING;

CREATE TABLE IF NOT EXISTS cookbook_orders (
    order_id TEXT PRIMARY KEY,
    customer_email TEXT NOT NULL,
    amount DOUBLE PRECISION NOT NULL,
    status TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
