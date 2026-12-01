#!/usr/bin/env bash
set -euo pipefail

NAMESPACE="${1:?Usage: install.sh NAMESPACE}"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"

echo "Kubernetes context: $(kubectl config current-context)"
echo "Installing Kafka in namespace: $NAMESPACE"

if [ -z "$(kubectl get namespace "$NAMESPACE" --ignore-not-found -o name)" ]; then
    kubectl create namespace "$NAMESPACE"
fi

# Protect existing legacy Kafka deployments.
for deployment in kafka kafka-2 kafka-3; do
    if [ -n "$(kubectl -n "$NAMESPACE" get deployment "$deployment" --ignore-not-found -o name)" ]; then
        echo "Legacy Kafka deployment detected. Refusing installation."
        exit 1
    fi
done

# Protect existing Kafka services.
if [ -n "$(kubectl -n "$NAMESPACE" get service kafka --ignore-not-found -o name)" ]; then
    SELECTOR=$(kubectl -n "$NAMESPACE" get service kafka \
        -o jsonpath='{.spec.selector.app}')

    if [ "$SELECTOR" != "kafka-portable" ]; then
        echo "Incompatible Kafka service detected. Refusing installation."
        exit 1
    fi
fi

# Protect retained storage if bootstrap configuration was lost.
if [ -z "$(kubectl -n "$NAMESPACE" get configmap kafka-bootstrap --ignore-not-found -o name)" ]; then
    kubectl get pv -o json | python3 -c '
import json
import sys

namespace = sys.argv[1]

for pv in json.load(sys.stdin)["items"]:
    claim = pv["spec"].get("claimRef", {})

    if (
        claim.get("namespace") == namespace
        and claim.get("name", "").startswith("data-kafka-broker-")
    ):
        sys.exit("Existing Kafka PV detected without bootstrap configuration.")
' "$NAMESPACE"
fi

echo "=== Bootstrap configuration ==="
"$SCRIPT_DIR/bootstrap.sh" "$NAMESPACE"

echo "=== Deploy Kafka ==="
kubectl -n "$NAMESPACE" apply -f "$SCRIPT_DIR/kafka.yaml"

kubectl -n "$NAMESPACE" rollout status \
    statefulset/kafka-broker --timeout=300s

echo "=== Protect persistent volumes ==="
for i in 0 1 2; do
    PV=$(kubectl -n "$NAMESPACE" get pvc "data-kafka-broker-$i" \
        -o jsonpath='{.spec.volumeName}')

    test -n "$PV"

    kubectl patch pv "$PV" \
        --type=merge \
        -p '{"spec":{"persistentVolumeReclaimPolicy":"Retain"}}'
done

echo "=== Disable storage formatting ==="
kubectl -n "$NAMESPACE" patch configmap kafka-bootstrap \
    --type=merge \
    -p '{"data":{"allow-format":"false"}}'

echo "=== Initialize topic ==="
kubectl -n "$NAMESPACE" apply -f "$SCRIPT_DIR/topic-init.yaml"

kubectl -n "$NAMESPACE" wait \
    --for=condition=complete \
    job/kafka-topic-init --timeout=240s

echo "=== Verify quorum ==="
kubectl -n "$NAMESPACE" exec kafka-broker-0 -c kafka -- \
    /opt/kafka/bin/kafka-metadata-quorum.sh \
    --bootstrap-server kafka:9092 \
    describe --status

echo "=== Verify topic ==="
TOPIC=$(kubectl -n "$NAMESPACE" exec kafka-broker-0 -c kafka -- \
    /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka:9092 \
    --describe --topic video-jobs)

echo "$TOPIC"

echo "$TOPIC" | grep -Eq 'PartitionCount:[[:space:]]+12[[:space:]]'
echo "$TOPIC" | grep -Eq 'ReplicationFactor:[[:space:]]+3[[:space:]]'
echo "$TOPIC" | grep -Eq 'min\.insync\.replicas=2([,[:space:]]|$)'

echo "=== Kafka installation complete ==="
kubectl -n "$NAMESPACE" get pods -o wide
kubectl -n "$NAMESPACE" get pvc

echo "Bootstrap address: kafka.${NAMESPACE}.svc.cluster.local:9092"
