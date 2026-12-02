#!/bin/bash
for num in 1 2 4; do
    echo "=== workers $num ==="
    docker compose up -d --scale worker=$num
    k6 run -e VUS=5 -e DURATION=5m loadtest/upload.js
done
