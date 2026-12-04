#!/usr/bin/env bash
# Проверка идемпотентности: физических дубликатов быть не должно,
# потому что (id, ver) одинаковые для повторно обработанных событий.
set -euo pipefail

echo "== Physical rows per id (before merge — duplicates are expected to share (id, ver)):"
docker compose exec clickhouse clickhouse-client \
  --query "SELECT id, count() FROM shop.shop_orders GROUP BY id HAVING count() > 1"

echo "== Logical rows (FINAL):"
DUPES=$(docker compose exec -T clickhouse clickhouse-client \
  --query "SELECT id, count() FROM shop.shop_orders FINAL GROUP BY id HAVING count() > 1")
if [ -n "$DUPES" ]; then
  echo "FAIL: logical duplicates found after merge:"
  echo "$DUPES"
  exit 1
fi
echo "OK: no logical duplicates."
