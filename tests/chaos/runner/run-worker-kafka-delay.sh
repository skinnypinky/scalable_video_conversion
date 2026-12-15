
#!/usr/bin/env bash
set -Eeuo pipefail

NAMESPACE="video-conversion"
CHAOS_NAMESPACE="chaos-mesh"
CHAOS_NAME="worker-kafka-delay"

BASE_URL="${BASE_URL:-http://localhost:8001}"
VIDEO="${VIDEO:-tests/videos/input/input.mp4}"
JOBS="${JOBS:-10}"
MANIFEST="chaos/network-worker-kafka-delay.yaml"

TIMESTAMP=$(date +%Y%m%d-%H%M%S)
RESULT_DIR="tests/chaos/results/${TIMESTAMP}-worker-kafka-delay"

mkdir -p "$RESULT_DIR"

log() {
    echo "[$(date -Is)] $*"
}

snapshot() {
    local label="$1"

    kubectl get pods -n "$NAMESPACE" -o wide \
        > "$RESULT_DIR/${label}-pods.txt" 2>&1 || true

    kubectl get hpa -n "$NAMESPACE" \
        > "$RESULT_DIR/${label}-hpa.txt" 2>&1 || true

    kubectl get events -n "$NAMESPACE" --sort-by=.lastTimestamp \
        > "$RESULT_DIR/${label}-events.txt" 2>&1 || true

    kubectl get networkchaos "$CHAOS_NAME" \
        -n "$CHAOS_NAMESPACE" -o yaml \
        > "$RESULT_DIR/${label}-networkchaos.yaml" 2>&1 || true
}

wait_for_condition() {
    local condition="$1"
    local timeout="$2"
    local elapsed=0

    log "Waiting for NetworkChaos condition: $condition"

    while (( elapsed < timeout )); do
        if kubectl get networkchaos "$CHAOS_NAME" \
            -n "$CHAOS_NAMESPACE" -o json 2>/dev/null |
            jq -e --arg condition "$condition" \
            '.status.conditions[]? |
             select(.type == $condition and .status == "True")' \
            >/dev/null; then
            log "$condition=True"
            return 0
        fi

        sleep 2
        elapsed=$((elapsed + 2))
    done

    log "Timeout waiting for $condition"
    return 1
}

cleanup() {
    log "Interrupted. Deleting NetworkChaos to trigger recovery."
    kubectl delete networkchaos "$CHAOS_NAME" \
        -n "$CHAOS_NAMESPACE" --wait=true || true
}

trap cleanup INT TERM

log "Starting experiment"
log "Results: $RESULT_DIR"

# Validate prerequisites
command -v kubectl >/dev/null
command -v jq >/dev/null
command -v curl >/dev/null

test -f "$VIDEO"
test -f "$MANIFEST"

# Capture baseline
snapshot "before"

# Start chaos experiment
log "Applying NetworkChaos manifest"
kubectl delete networkchaos "$CHAOS_NAME" \
    -n "$CHAOS_NAMESPACE" --ignore-not-found --wait=true

kubectl apply -f "$MANIFEST"

# Do not submit jobs until injection has succeeded
wait_for_condition "AllInjected" 90

snapshot "during"

# Submit workload
log "Submitting $JOBS video jobs"

for i in $(seq 1 "$JOBS"); do
    log "Submitting job $i/$JOBS"

    {
        echo "Job $i"
        echo "Timestamp: $(date -Is)"
        curl -sS \
            -w "\nHTTP status: %{http_code}\n" \
            -F "file=@${VIDEO}" \
            "$BASE_URL/upload"
        echo
    } >> "$RESULT_DIR/uploads.txt" || true
done

# Capture state after workload submission
snapshot "after-upload"

# Allow the two-minute experiment to finish and recover
wait_for_condition "AllRecovered" 240

# Capture final state
snapshot "final"

kubectl logs deployment/ffmpeg-worker \
    -n "$NAMESPACE" --all-pods=true --since=15m \
    > "$RESULT_DIR/worker-logs.txt" 2>&1 || true

kubectl describe networkchaos "$CHAOS_NAME" \
    -n "$CHAOS_NAMESPACE" \
    > "$RESULT_DIR/networkchaos-description.txt" 2>&1 || true

log "Experiment completed"
log "Results saved in $RESULT_DIR"
