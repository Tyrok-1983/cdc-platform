CREATE DATABASE IF NOT EXISTS shop;

-- идемпотентная запись: ReplacingMergeTree(ver) с ORDER BY id —
-- при повторной обработке события (тот же id + тот же ver) дубль схлопывается при слиянии.
-- ver = source.lsn события Debezium (позиция WAL): монотонно возрастает, у снапшот-событий 0.
-- ts_ms не годится: два UPDATE в одну миллисекунду схлопнулись бы в произвольную версию.

-- Удаления: DELETE в Postgres пишется как строка-надгробие (op='d', deleted=1,
-- before-образ). FINAL выбирает строку с максимальным ver, поэтому после DELETE
-- у id не остаётся «живой» версии. Живые данные читаются только так:
--   SELECT ... FROM shop_orders FINAL WHERE deleted = 0
CREATE TABLE IF NOT EXISTS shop.shop_orders
(
    id           Int64,
    customer     String,
    amount       Decimal(38, 4),
    status       String,
    op           String,        -- c / u / d / r
    deleted      UInt8 DEFAULT 0,
    ver          Int64,         -- source.lsn события Debezium (0 для снапшота)
    processed_at DateTime
    )
    ENGINE = ReplacingMergeTree(ver)
    ORDER BY id;
