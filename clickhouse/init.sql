
CREATE DATABASE IF NOT EXISTS shop;

-- идемпотентная запись: ReplacingMergeTree(ver) с ORDER BY id —
-- при повторной обработке события (тот же id + тот же ver) дубль схлопывается при слиянии,
-- чтение через SELECT ... FINAL
CREATE TABLE IF NOT EXISTS shop.shop_orders
(
    id           Int64,
    customer     String,
    amount       Decimal(38, 4),
    status       String,
    op           String,        -- c / u / d / r
    ver          Int64,         -- source.ts_ms события Debezium
    processed_at DateTime
)
ENGINE = ReplacingMergeTree(ver)
ORDER BY id;
