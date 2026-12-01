#!/bin/sh
set -eu

NAMESPACE="${1:?Usage: bootstrap.sh NAMESPACE}"

kubectl get namespace "$NAMESPACE" >/dev/null

if kubectl -n "$NAMESPACE" get configmap kafka-bootstrap \
    >/dev/null 2>&1; then
    echo "Bootstrap configuration already exists."
    exit 0
fi

if kubectl -n "$NAMESPACE" get pvc -o name |
    grep -q 'persistentvolumeclaim/data-kafka-broker-'; then
    echo "Existing Kafka PVCs found. Refusing to generate new IDs."
    exit 1
fi

random_id() {
    python3 -c 'import uuid, base64; print(base64.urlsafe_b64encode(uuid.uuid4().bytes).decode().rstrip("="))'
}

kubectl -n "$NAMESPACE" create configmap kafka-bootstrap \
    --from-literal=cluster-id="$(random_id)" \
    --from-literal=controller-0-id="$(random_id)" \
    --from-literal=controller-1-id="$(random_id)" \
    --from-literal=controller-2-id="$(random_id)" \
    --from-literal=allow-format=true
