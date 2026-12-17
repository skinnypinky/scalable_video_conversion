#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

cd "$SCRIPT_DIR/../../.."

exec "${PYTHON:-python3}" -u \
    -m tests.chaos.runner.run_worker_kafka_delay
