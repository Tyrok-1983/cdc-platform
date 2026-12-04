#!/usr/bin/env bash
# Хаос-тест: kill консюмера посреди батча и рестарт.
# После восстановления запустить scripts/verify-idempotency.sh — дублей быть не должно,
# offset не теряется (auto.offset.reset=earliest + идемпотентная запись).
set -euo pipefail

# создать нагрузку фоном (по желанию раскомментируйте):
# for i in $(seq 1 50); do
#   docker compose exec postgres psql -U postgres -d shop -c \
#     "INSERT INTO shop.orders (customer, amount, status) VALUES ('chaos', $i, 'NEW');" &
# done

echo "Killing consumer mid-batch..."
docker compose kill consumer
sleep 2
echo "Restarting consumer..."
docker compose up -d consumer
echo "Now run: scripts/verify-idempotency.sh"
