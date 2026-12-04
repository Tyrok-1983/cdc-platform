#!/usr/bin/env bash
set -euo pipefail

echo "Registering connector shop-source..."
curl -s -X POST http://localhost:8083/connectors \
     -H "Content-Type: application/json" \
     -d @connect/postgres-connector.json
echo
echo "Current connectors:"
curl -s http://localhost:8083/connectors
echo
