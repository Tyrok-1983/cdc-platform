
CREATE DATABASE IF NOT EXISTS shop;

CREATE TABLE IF NOT EXISTS shop.shop_orders
(
    id           Int64,
    customer     String,
    amount       Decimal(38, 4),
    status       String,
    op           String,
    ver          Int64,
    processed_at DateTime
)
ENGINE = ReplacingMergeTree(ver)
ORDER BY id;
