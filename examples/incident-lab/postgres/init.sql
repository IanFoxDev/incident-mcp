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

-- Knobs the scenarios turn.
CREATE TABLE lab_settings (key text PRIMARY KEY, value int NOT NULL);
INSERT INTO lab_settings VALUES ('charge_delay_ms', 0);

-- The service's own role.
CREATE ROLE orders LOGIN PASSWORD 'orders';
GRANT SELECT, INSERT, UPDATE ON orders, lab_settings TO orders;
GRANT USAGE ON SEQUENCE orders_id_seq TO orders;

-- incident-mcp's role: reads, and sees every session and statement.
CREATE ROLE incident_ro LOGIN PASSWORD 'incident_ro';
GRANT pg_monitor TO incident_ro;
GRANT SELECT ON orders, lab_settings TO incident_ro;

-- A role incident-mcp must refuse: it can write.
CREATE ROLE careless LOGIN PASSWORD 'careless';
GRANT pg_monitor TO careless;
GRANT SELECT, INSERT ON orders TO careless;
