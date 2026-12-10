#!/usr/bin/env bash
set -euo pipefail

echo "== 1. Connect REST API (expect [])"
curl -s http://localhost:8083/connectors; echo

echo "== 2. Insert a test row into PostgreSQL"
docker compose exec postgres psql -U postgres -d shop -c \
  "INSERT INTO shop.orders (customer, amount, status) VALUES ('smoke-test', 42.42, 'PAID');"

echo "== 3. Poll ClickHouse up to 60s (SELECT ... FINAL WHERE deleted = 0)"
rows=0
for i in $(seq 1 60); do
  rows=$(docker compose exec -T clickhouse clickhouse-client \
    --query "SELECT count() FROM shop.shop_orders FINAL WHERE deleted = 0" 2>/dev/null || echo 0)
  if [ "${rows:-0}" -ge 1 ]; then break; fi
  sleep 1
done
if [ "${rows:-0}" -lt 1 ]; then
  echo "FAIL: no rows in shop.shop_orders after 60s — проверьте логи connect и consumer"
  exit 1
fi
docker compose exec clickhouse clickhouse-client \
  --query "SELECT id, customer, amount, status, op FROM shop.shop_orders FINAL WHERE deleted = 0 ORDER BY id"
echo "OK: событие дошло до ClickHouse"
