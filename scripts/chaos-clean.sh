#!/usr/bin/env bash
set -euo pipefail
docker compose exec toxiproxy toxiproxy-cli toxic remove clickhouse -n timeout_downstream || true
docker compose exec toxiproxy toxiproxy-cli toxic remove kafka -n latency_downstream || true
echo "Toxics removed"
