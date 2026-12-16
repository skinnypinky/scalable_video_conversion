#!/bin/bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

: "${NFS_SERVER:?Set NFS_SERVER to the NFS server address}"

if [[ ! "$NFS_SERVER" =~ ^[a-zA-Z0-9][a-zA-Z0-9.-]*$ ]]; then
    echo "Invalid NFS server address" >&2
    exit 1
fi

EXISTING_SERVER=$(kubectl get pv shared-video-pv \
    --ignore-not-found \
    -o jsonpath='{.spec.nfs.server}')

if [[ -n "$EXISTING_SERVER" && "$EXISTING_SERVER" != "$NFS_SERVER" ]]; then
    echo "Existing PV uses $EXISTING_SERVER" >&2
    echo "Refusing to change existing NFS storage to $NFS_SERVER" >&2
    exit 1
fi

sed "s/NFS_SERVER_PLACEHOLDER/$NFS_SERVER/g" \
    "$SCRIPT_DIR/shared-storage.yaml.template" |
    kubectl -n video-conversion apply -f - "$@"
