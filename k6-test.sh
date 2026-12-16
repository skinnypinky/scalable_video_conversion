#!/bin/bash
set -euo pipefail

for num in 1 2 4; do
    echo "=== workers $num ==="

    docker compose up -d --scale worker="$num"

    k6 run \
        -e BASE_URL=http://localhost:8000 \
        -e VUS=5 \
        -e DURATION=5m \
        loadtest/upload.js
done
