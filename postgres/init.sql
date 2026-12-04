
CREATE SCHEMA IF NOT EXISTS shop;

CREATE TABLE IF NOT EXISTS shop.orders (
    id         BIGSERIAL PRIMARY KEY,
    customer   TEXT          NOT NULL,
    amount     NUMERIC(12,2) NOT NULL,
    status     TEXT          NOT NULL DEFAULT 'NEW',
    updated_at TIMESTAMPTZ   NOT NULL DEFAULT now()
);

-- полные before/after-образы для событий UPDATE/DELETE
ALTER TABLE shop.orders REPLICA IDENTITY FULL;

-- пользователь только для CDC-репликации
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'cdc_user') THEN
        CREATE USER cdc_user WITH REPLICATION PASSWORD 'cdc_pass';
    END IF;
END
$$;

GRANT USAGE ON SCHEMA shop TO cdc_user;
GRANT SELECT ON ALL TABLES IN SCHEMA shop TO cdc_user;
GRANT SELECT ON ALL SEQUENCES IN SCHEMA shop TO cdc_user;

-- publication для pgoutput создаётся заранее и передаётся cdc_user:
-- без права CREATE на базе Debezium не сможет создать её сам и упадёт на старте
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_publication WHERE pubname = 'dbz_publication') THEN
        CREATE PUBLICATION dbz_publication FOR ALL TABLES;
    END IF;
END
$$;

ALTER PUBLICATION dbz_publication OWNER TO cdc_user;
