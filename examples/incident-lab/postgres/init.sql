-- The orders database of the lab.
CREATE EXTENSION pg_stat_statements;

CREATE TABLE orders (
    id             bigserial PRIMARY KEY,
    customer_email text        NOT NULL,
    amount_cents   bigint      NOT NULL,
    status         text        NOT NULL DEFAULT 'new',
    created_at     timestamptz NOT NULL DEFAULT now()
);
-- No index on customer_email: the slow-query scenario looks orders up by it.

-- 300k orders, so that a full scan is slow enough to stand out.
INSERT INTO orders (customer_email, amount_cents, status)
SELECT 'customer' || i || '@example.com', 100 + i % 50000, 'charged'
FROM generate_series(1, 300000) AS i;
ANALYZE orders;

-- Each attempt to charge an order at the PSP. Billing writes one row per
-- charge; nothing stops it from charging an order twice, which is what the
-- double-charge scenario shows.
CREATE TABLE charges (
    id           bigserial PRIMARY KEY,
    order_id     bigint      NOT NULL REFERENCES orders (id),
    attempt      int         NOT NULL,
    psp_ref      text        NOT NULL UNIQUE,
    amount_cents bigint      NOT NULL,
    status       text        NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX charges_order_id ON charges (order_id);

INSERT INTO charges (order_id, attempt, psp_ref, amount_cents, status, created_at)
SELECT id, 1, 'ch_' || substr(md5(id::text), 1, 16), amount_cents, 'succeeded', created_at
FROM orders;
ANALYZE charges;

-- Knobs the scenarios turn.
CREATE TABLE lab_settings (key text PRIMARY KEY, value int NOT NULL);
INSERT INTO lab_settings VALUES ('charge_delay_ms', 0);

-- The service's own role.
CREATE ROLE orders LOGIN PASSWORD 'orders';
GRANT SELECT, INSERT, UPDATE ON orders, lab_settings TO orders;
GRANT SELECT, INSERT ON charges TO orders;
GRANT USAGE ON SEQUENCE orders_id_seq, charges_id_seq TO orders;

-- incident-mcp's role: reads, and sees every session and statement.
CREATE ROLE incident_ro LOGIN PASSWORD 'incident_ro';
GRANT pg_monitor TO incident_ro;
GRANT SELECT ON orders, charges, lab_settings TO incident_ro;

-- A role incident-mcp must refuse: it can write.
CREATE ROLE careless LOGIN PASSWORD 'careless';
GRANT pg_monitor TO careless;
GRANT SELECT, INSERT ON orders TO careless;

-- Statement statistics start with the service, not with the seed above.
SELECT pg_stat_statements_reset();
