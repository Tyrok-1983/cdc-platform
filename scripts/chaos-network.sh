#!/usr/bin/env bash
# Сетевые сбои через Toxiproxy.
# 1) Переключить консюмер на прокси:  CLICKHOUSE_HOST=toxiproxy CLICKHOUSE_PORT=18123 docker compose up -d consumer
#    (для Kafka-прокси: KAFKA_BOOTSTRAP=toxiproxy:19092)
# 2) Запустить этот скрипт, наблюдать поведение в Grafana/Kafka UI.
# 3) Убрать токсины: scripts/chaos-clean.sh
set -euo pipefail

CLI="docker compose exec toxiproxy toxiproxy-cli"

# ClickHouse: timeout 2 секунды на 50% соединений
$CLI toxic add clickhouse -t timeout -a timeout=2000 -a toxicity=0.5 --downstream
echo "Added: clickhouse timeout 2s (50%)"

# Kafka: латентность 500мс
$CLI toxic add kafka -t latency -a latency=500 -a toxicity=1.0 --downstream
echo "Added: kafka latency 500ms (100%)"
