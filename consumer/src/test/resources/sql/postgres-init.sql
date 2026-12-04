
CREATE SCHEMA IF NOT EXISTS shop;

CREATE TABLE IF NOT EXISTS shop.orders (
    id         BIGSERIAL PRIMARY KEY,
    customer   TEXT          NOT NULL,
    amount     NUMERIC(12,2) NOT NULL,
    status     TEXT          NOT NULL DEFAULT 'NEW',
    updated_at TIMESTAMPTZ   NOT NULL DEFAULT now()
);

ALTER TABLE shop.orders REPLICA IDENTITY FULL;

-- publication создаётся заранее, владелец — пользователь тест-контейнера;
-- коннектор в тесте идёт с publication.autocreate.mode=disabled
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM pg_publication WHERE pubname = 'dbz_publication') THEN
        CREATE PUBLICATION dbz_publication FOR ALL TABLES;
    END IF;
END $$;
