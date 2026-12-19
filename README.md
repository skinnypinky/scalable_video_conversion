# Scalable Video Conversion

Cloud Computing (5DV192) project by Linus Jonsson and Alexander Teglund.

The REST API accepts MP4 uploads and submits jobs to Kafka. FFmpeg workers convert videos to WebM (VP9) and store results and JSON job statuses on a shared filesystem. Kubernetes workers scale automatically with KEDA based on Kafka consumer lag, and the REST API scales independently using CPU-based HPA.

## Local development

Requires Docker and Docker Compose. Run commands from the project root.

```bash
mkdir -p tests/videos/{input,output,status}
docker compose up -d --build
docker compose ps -a
```

Compose starts Kafka 4.1.2, creates the `video-jobs` topic with 12 partitions, and starts the REST API and worker. The API is available at http://localhost:8000/docs. Kafka is available to host clients at `localhost:9092`.

Scale workers manually or stop the application:

```bash
docker compose up -d --scale worker=3
docker compose down
```

Kafka data is kept in a named Docker volume, and video data in `tests/videos/`. Do not use `docker compose down -v` unless you intend to delete Kafka data. The optional `tests/producer.py` script submits jobs directly to Kafka; install `worker/requirements.txt` in a Python virtual environment to use it.

## Kubernetes development

Requires Docker, kind, kubectl and Helm. These instructions assume an existing kind cluster named `demo1` on a Debian host, with three worker nodes (`demo1-worker`, `demo1-worker2`, `demo1-worker3`).

**Choose one Kafka deployment path:**

- **Existing migrated cluster:** use the legacy Kafka manifests and their existing initialized volumes, following the instructions below.
- **Fresh Kubernetes installation:** use the [portable Kafka installer](#portable-kafka-deployment). Do not apply the legacy Kafka manifests to the same namespace.

Docker Compose remains the simplest option for local development without Kubernetes. See [Kubespray evaluation](#kubespray-evaluation) for VM setup.

### Host setup

Persist the inotify limits to avoid file-watcher failures when running multiple kind nodes:

```bash
sudo tee /etc/sysctl.d/99-kind-inotify.conf <<'SYSCTL'
fs.inotify.max_user_instances = 1024
fs.inotify.max_user_watches = 524288
SYSCTL
sudo sysctl -p /etc/sysctl.d/99-kind-inotify.conf
```

For a fresh NFS setup, install the server and create the shared directories:

```bash
sudo apt install nfs-kernel-server nfs-common
sudo mkdir -p /srv/video-conversion/{input,output,status}
sudo chown -R "$(id -u):$(id -g)" /srv/video-conversion
docker network inspect kind \
    --format '{{range .IPAM.Config}}{{println .Subnet .Gateway}}{{end}}'
```

Our kind network uses `172.20.0.0/16` with gateway `172.20.0.1`. Adjust the subnet in the export if your network differs. The NFS server address is supplied through the NFS_SERVER environment variable. Assuming no existing NFSv4 root export, configure the dedicated export (if already configured, verify it instead):

```bash
sudo mkdir -p /etc/exports.d
echo "/srv/video-conversion 172.20.0.0/16(rw,sync,fsid=0,no_subtree_check,all_squash,anonuid=$(id -u),anongid=$(id -g))" | \
    sudo tee /etc/exports.d/video-conversion.exports
sudo systemctl enable --now nfs-kernel-server
sudo exportfs -rav
sudo exportfs -v

for node in $(kind get nodes --name demo1); do
    docker exec "$node" sh -c \
        'command -v mount.nfs || (apt-get update && apt-get install -y nfs-common)'
done
```

### Prepare application images and namespace

```bash
docker build -t video-worker:local ./worker
docker build -t video-conversion-api:local ./restservice
docker pull apache/kafka:4.1.2
kind load docker-image video-worker:local video-conversion-api:local apache/kafka:4.1.2 --name demo1

kubectl config use-context kind-demo1
kubectl create namespace video-conversion --dry-run=client -o yaml | kubectl apply -f -
kubectl config set-context --current --namespace=video-conversion
```

### Kafka option A: existing migrated cluster only

```bash
# Verify the existing Kafka volumes before applying the manifests.
kubectl get pvc kafka-storage kafka-2-storage kafka-3-storage
```

All three Kafka PVCs must already exist and be Bound to the initialized storage for this cluster. If they do not, stop here; do not create or format replacement storage as part of this procedure.

```bash
kubectl apply -f k8s/kafka-storage.yaml
kubectl apply -f k8s/kafka-1-config.yaml
kubectl apply -f k8s/kafka-1-service.yaml
kubectl apply -f k8s/kafka.yaml
kubectl apply -f k8s/kafka-2.yaml
kubectl apply -f k8s/kafka-3.yaml

kubectl rollout status deployment/kafka --timeout=180s
kubectl rollout status deployment/kafka-2 --timeout=180s
kubectl rollout status deployment/kafka-3 --timeout=180s

kubectl exec deployment/kafka-2 -c kafka -- \
    /opt/kafka/bin/kafka-metadata-quorum.sh \
    --bootstrap-server kafka:9092 describe --status

kubectl exec deployment/kafka-2 -c kafka -- \
    /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka:9092 --describe --topic video-jobs

kubectl exec deployment/kafka-2 -c kafka -- \
    /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka:9092 --describe --under-replicated-partitions
```

Verify three voting controllers, 12 job partitions with replication factor 3 and minimum ISR 2, and no under-replicated partitions. The existing topic must not be recreated. If broker configuration changes require restarts, restart only one broker at a time and verify that metadata and topic replicas have caught up before proceeding.

### Kafka option B: fresh installation only

After preparing the images and namespace above, use:

```bash
./k8s/kafka-portable/install.sh video-conversion
```

See [Portable Kafka Deployment](#portable-kafka-deployment) for requirements and safety notes. Do not run option A for a fresh installation.

### Deploy the API and workers (either Kafka option)

Ensure that the shared NFS export matches the target environment. Set NFS_SERVER to the address reachable from the Kubernetes nodes. For kind, this is normally the IPv4 gateway of the kind Docker network. For Kubespray, use the address of the configured NFS server.

The storage deployment script refuses to change the NFS server address of an existing persistent volume.

```bash
# Example for a kind network using gateway 172.20.0.1
NFS_SERVER=172.20.0.1 ./k8s/apply-shared-storage.sh
kubectl apply -f k8s/worker.yaml
kubectl apply -f k8s/rest-api-deployment.yaml
kubectl get pods -o wide
kubectl get pvc
```

Each Kafka broker uses a separate 5 GiB ReadWriteOnce PVC. The kind installations use the `standard` StorageClass, and their Kafka PVs have been patched to use the `Retain` reclaim policy. The API and workers share an NFS ReadWriteMany PVC mounted at `/app/tests/videos`. Clients bootstrap through `kafka.video-conversion.svc.cluster.local:9092`. The legacy brokers advertise the `kafka-1`, `kafka-2` and `kafka-3` Services; the portable brokers advertise stable StatefulSet pod hostnames through `kafka-headless`.

When updating the locally tagged application images on an existing kind cluster, rebuild and reload them, then restart the corresponding Deployments and verify their rollouts. Applying an unchanged manifest does not necessarily restart pods. Avoid reapplying the worker's fixed replica count during an active scaling experiment.

For direct API access without Traefik, optionally use a separate terminal:

```bash
kubectl port-forward service/rest-api 8001:8000
```

API documentation: http://localhost:8001/docs while forwarding. For normal external access, use [Traefik ingress](#traefik-ingress).

### Worker autoscaling

Preload KEDA images into kind to avoid depending on registry access from the nodes during startup:

```bash
for component in keda keda-admission-webhooks keda-metrics-apiserver; do
    docker pull "ghcr.io/kedacore/$component:2.21.1" && \
    kind load docker-image "ghcr.io/kedacore/$component:2.21.1" --name demo1 || break
done
```

Install KEDA after all three images load successfully:

```bash
helm repo add kedacore https://kedacore.github.io/charts
helm repo update
helm upgrade --install keda kedacore/keda \
    --namespace keda --create-namespace --version 2.21.1 \
    -f k8s/helm/keda-values.yaml --wait
kubectl apply -f k8s/keda.yaml
kubectl get scaledobject
kubectl get hpa -w
```

KEDA scales FFmpeg workers between one and three replicas, targeting two outstanding Kafka jobs per replica. Monitor pods in another terminal with `kubectl get pods -l app=ffmpeg-worker -w`.

### REST API autoscaling

Install Metrics Server in the kind development cluster (first-time installation):

```bash
docker pull registry.k8s.io/metrics-server/metrics-server:v0.9.1
kind load docker-image registry.k8s.io/metrics-server/metrics-server:v0.9.1 --name demo1
kubectl apply -f https://github.com/kubernetes-sigs/metrics-server/releases/download/v0.9.1/components.yaml
kubectl patch deployment metrics-server -n kube-system --type=json \
    -p='[{"op":"add","path":"/spec/template/spec/containers/0/args/-","value":"--kubelet-insecure-tls"},{"op":"replace","path":"/spec/template/spec/containers/0/imagePullPolicy","value":"IfNotPresent"}]'
kubectl rollout status deployment/metrics-server -n kube-system --timeout=120s
kubectl get apiservice v1beta1.metrics.k8s.io
kubectl top nodes
kubectl top pods
kubectl apply -f k8s/rest-api-hpa.yaml
kubectl get hpa
```

The insecure kubelet TLS flag is for local kind testing only; configure certificate validation for the final VM deployment. Do not append the same flag again if it is already configured.

The API HPA scales from one to three replicas, targeting 60% of the `100m` CPU request (60m per replica). Kubernetes manages the replica count. Startup, readiness and liveness probes use `/healthz`, which checks HTTP responsiveness, not Kafka or NFS availability. Verify with `curl -fsS http://localhost:8001/healthz` while port forwarding is active.

Monitor scaling using `kubectl get hpa -w` and `kubectl get pods -l app=rest-api -o wide -w`. For API-only load tests, send GET requests to `http://rest-api:8000/openapi.json` from inside the cluster using persistent HTTP connections, rather than port forwarding. The default HPA scale-down stabilization window is five minutes.

## Testing the API

Place an MP4 at `tests/videos/input/input.mp4`, or generate one using FFmpeg:

```bash
mkdir -p tests/videos/input
ffmpeg -f lavfi -i testsrc2=size=1280x720:rate=30 -t 10 \
    -c:v libx264 -pix_fmt yuv420p tests/videos/input/input.mp4
```

Choose a base URL: `http://localhost:8000` for Compose, `http://localhost:8001` for Kubernetes port forwarding, or `http://$NODE_IP:30080` for Traefik (see the ingress section below). The example uses port forwarding:

```bash
BASE_URL=http://localhost:8001
JOB_ID=$(curl -fsS -F 'file=@tests/videos/input/input.mp4' "$BASE_URL/upload" \
    | python3 -c 'import json,sys; print(json.load(sys.stdin)["job_id"])')
curl -fsS "$BASE_URL/status/$JOB_ID"
```

Once the job is `COMPLETED`, download the result from the same terminal:

```bash
curl -fsS -o /tmp/converted.webm "$BASE_URL/get/$JOB_ID"
ffprobe -hide_banner /tmp/converted.webm
```

| Method | Endpoint | Description |
|---|---|---|
| POST | `/upload` | Submit a video |
| GET | `/status/{job_id}` | Retrieve job status |
| GET | `/get/{job_id}` | Download converted video |
| GET | `/healthz` | HTTP health check |

To test Kubernetes autoscaling, submit a batch using the selected Kubernetes `BASE_URL`:

```bash
for i in {1..18}; do
    curl -fsS -F 'file=@tests/videos/input/input.mp4' "$BASE_URL/upload"
    echo
done
```

## Traefik ingress

Install Traefik using Helm:

```bash
helm repo add traefik https://traefik.github.io/charts
helm repo update

docker pull traefik:v3.7.20
kind load docker-image traefik:v3.7.20 --name demo1

helm upgrade --install traefik traefik/traefik \
    --namespace traefik \
    --create-namespace \
    --version 42.4.3 \
    -f k8s/helm/traefik-values.yaml \
    --wait --timeout 3m

kubectl apply -f k8s/rest-api-ingress.yaml
```

Access the REST API through Traefik:

```bash
NODE_IP=$(kubectl get node demo1-worker \
    -o jsonpath='{.status.addresses[?(@.type=="InternalIP")].address}')

curl "http://$NODE_IP:30080/healthz"
```

Swagger UI is available at `http://<NODE_IP>:30080/docs`, substituting the actual node IP.

Direct API port forwarding is no longer required when
the NodePort is reachable.

### Validation

- End-to-end video conversion through Traefik.
- Load balancing across three REST API replicas.
- 567,632 successful GET requests to `/openapi.json` over 120 seconds through Traefik.
- Zero failed requests with 16 concurrent clients using persistent HTTP connections. This is a preliminary HTTP-only test, not a video upload throughput benchmark.
- Automatic scaling: 1 -> 2 -> 3 -> 2 -> 1 replicas.

The current ingress uses one Traefik replica and HTTP
without TLS or authentication for local development.

## Kafka Replication and Fault Tolerance

The Kubernetes deployment runs three Apache Kafka 4.1.2 brokers using a dynamic KRaft controller quorum.

### Configuration

- Three combined broker/controller instances.
- One broker per Kubernetes worker node.
- Independent 5 GiB persistent volumes with Retain reclaim policies.
- Twelve partitions in the `video-jobs` topic.
- Replication factor of 3 for job messages and consumer offsets.
- Minimum in-sync replicas of 2.
- REST API producer acknowledgements set to `all`.
- Shared bootstrap Service providing access to all available brokers.
- Balanced preferred partition leadership.

### Fault-tolerance experiment

The original single-broker Kafka cluster was migrated to a three-broker cluster while preserving its cluster identity, existing topic identities and committed consumer offsets.

A baseline video conversion was performed with all three brokers online. Broker 1, which was the active controller leader, was then scaled down to zero replicas.

Kafka automatically elected broker 2 as the new controller leader. All twelve job partitions remained available with two in-sync replicas.

A new video was uploaded, converted and downloaded successfully while broker 1 remained offline.

| Metric | Baseline | Broker outage |
|---|---|---|
| Available brokers | 3 | 2 |
| Available job partitions | 12 | 12 |
| In-sync replicas per job partition | 3 | 2 |
| Video codec | VP9 | VP9 |
| Resolution | 1280 × 720 | 1280 × 720 |
| Duration | 10 seconds | 10 seconds |
| Output size | 2,538,177 bytes | 2,538,177 bytes |
| Successful conversion | Yes | Yes |

Broker 1 was subsequently restored. All controller metadata and topic replicas resynchronized, with zero under-replicated partitions and zero consumer lag. A preferred replica election restored balanced partition leadership.

The two WebM files had the same size and reported media properties but different SHA-256 checksums. Byte-for-byte equality was not demonstrated.

### Limitations

This experiment demonstrates application availability during a controlled single-broker outage. It does not establish abrupt crash tolerance, exactly-once processing or physical-host fault tolerance.

The local kind cluster runs on a single physical host. The legacy Kafka manifests require the initialized cluster storage. A separate portable StatefulSet installer is available and has been tested on kind.

## Worker Fault Tolerance

Workers implement at-least-once Kafka message processing
with duplicate suppression and persistent job statuses.

### Recovery mechanisms

- Manual Kafka offset commits after terminal job status.
- Atomic video publication using temporary files and os.replace().
- Atomic JSON status updates on shared NFS storage.
- Per-job filesystem locks to prevent concurrent processing.
- Duplicate suppression for previously completed jobs.
- Job-specific orphaned temporary file cleanup on redelivery.
- SIGTERM handling for Kubernetes pod termination.
- A maximum of three recorded FFmpeg conversion failures.
- Persistent conversion failure counters.
- Terminal FAILED status for exhausted conversion retries.

### Experimental validation

| Experiment | Result |
|---|---|
| Cross-node NFS locking | Passed |
| Worker termination during conversion | Passed |
| Job recovery on another Kubernetes node | Passed |
| Abrupt container termination (exit code 137) | Passed |
| Automatic container restart and job redelivery | Passed |
| Incomplete video download prevention | Passed |
| Duplicate job suppression | Passed |
| Orphaned temporary file cleanup | Passed |
| Invalid video with three failed attempts | Passed |
| Subsequent valid conversion | Passed |

Controlled worker termination and abrupt container termination
were tested using a 30-second, 1280x720 MP4 input.

The replacement worker completed the controlled termination
test in 77.99 seconds and the abrupt crash test in 79.25 seconds.
Both recovered videos were successfully downloaded and verified
as 30-second VP9 WebM files.

A duplicate Kafka message was also submitted. The worker skipped
conversion, removed the abandoned temporary file and preserved
the original output checksum and modification time.

An intentionally invalid video reached FAILED after three
conversion failures without restarting the worker. A subsequent
valid video completed successfully in 22.27 seconds.

### Limitations

Recovery restarts conversion from the beginning rather than
resuming from a checkpoint. Processing is not transactionally
exactly-once.

NFS remains a single point of failure. All kind nodes share
one physical host.

Malformed Kafka messages, prolonged infrastructure failures
and retry-counter recovery across worker restarts require
additional testing. Orphan cleanup is performed when the
corresponding job is redelivered.

## Portable Kafka Deployment

A reusable Kafka deployment is available in
k8s/kafka-portable/ for fresh Kubernetes installations.

### Installation

Requirements:

- At least three schedulable Kubernetes nodes.
- A working default StorageClass.
- Standard cluster.local Kubernetes DNS domain.
- kubectl and Python 3.
- Permissions to create resources and patch persistent volumes.

For a fresh application namespace, run:

    ./k8s/kafka-portable/install.sh video-conversion

The installer automatically performs:

- Namespace creation.
- Unique Kafka cluster and controller ID generation.
- Three-replica Kafka StatefulSet deployment.
- Automatic KRaft quorum initialization.
- Broker distribution using required pod anti-affinity.
- Persistent volume provisioning.
- Persistent volume reclaim policy configuration.
- Storage formatting protection.
- Automatic video-jobs topic creation.
- Topic configuration verification.

### Kafka configuration

| Property | Value |
|---|---|
| Kafka version | 4.1.2 |
| Brokers | 3 |
| KRaft controllers | 3 |
| Partitions | 12 |
| Replication factor | 3 |
| Minimum in-sync replicas | 2 |
| Storage per broker | 5 GiB |
| Internal bootstrap address | kafka:9092 |

### Experimental validation

| Experiment | Result |
|---|---|
| Fresh cluster initialization | Passed |
| Automatic topic creation | Passed |
| Full cluster shutdown and restart | Passed |
| Cluster and topic identity persistence | Passed |
| Message persistence | Passed |
| Single-broker outage | Passed |
| Message publication during outage | Passed |
| Full replication recovery | Passed |
| Installer repeatability | Passed |
| Legacy cluster protection | Passed |
| Completely fresh scripted installation | Passed |

### Important notes

The portable StatefulSet deployment is intended for fresh
installations, not in-place migration of existing Kafka data.

The installer refuses to overwrite the existing legacy Kafka
deployments. Existing kind deployments can continue using
their original Kafka manifests.

Preserve the kafka-bootstrap ConfigMap together with the
persistent volumes. Automatic storage formatting is disabled
after successful initialization.

Permanent disk loss and controller replacement require a
separate recovery procedure.

The portable deployment was validated on kind and Kubespray.

## Monitoring and Observability

The application uses Prometheus and Grafana through the
kube-prometheus-stack Helm chart.

### Monitoring components

- Prometheus: metric collection and storage.
- Grafana: visualization and experiment dashboards.
- kube-state-metrics: Kubernetes object and replica metrics.
- Node Exporter: node resource metrics.
- KEDA metrics: Kafka consumer lag.
- Prometheus Python client: application-specific metrics.

### Installation

    helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
    helm repo update

    helm upgrade --install monitoring \
        prometheus-community/kube-prometheus-stack \
        --namespace monitoring \
        --create-namespace \
        --version "$(cat k8s/helm/prometheus-version.txt)" \
        -f k8s/helm/prometheus-values.yaml \
        --wait --timeout 5m

Enable KEDA operator metrics using the configuration in
`k8s/helm/keda-values.yaml` (included in the KEDA installation above).

For an existing monitoring release migrating Grafana from RollingUpdate to Recreate, the old `rollingUpdate` field may need to be removed before the Helm upgrade:

```bash
kubectl -n monitoring patch deployment monitoring-grafana \
    --type=merge \
    -p '{"spec":{"strategy":{"type":"Recreate","rollingUpdate":null}}}'
```

This is not required for a fresh installation. Export any needed metrics and custom dashboards before migrating ephemeral storage to PVCs. The migration can discard the old ephemeral history. On kind, preload any required images if registry access from cluster nodes fails.

Apply the monitoring resources after installing the application:

    kubectl apply -f k8s/monitoring/keda-monitor.yaml
    kubectl -n video-conversion apply -f k8s/monitoring/rest-api-monitor.yaml
    kubectl -n video-conversion apply -f k8s/monitoring/worker-monitor.yaml
    kubectl apply -f k8s/monitoring/grafana-dashboard.yaml

### Access

Prometheus:

    kubectl -n monitoring port-forward svc/monitoring-kube-prometheus-prometheus 9090:9090

Grafana:

    kubectl -n monitoring port-forward svc/monitoring-grafana 3000:80

The dashboard is named Scalable Video Conversion and is available at http://localhost:3000/d/scalable-video-conversion.

Retrieve the Grafana admin password locally when needed:

```bash
kubectl -n monitoring get secret monitoring-grafana \
    -o jsonpath='{.data.admin-password}' | base64 -d
echo
```

Do not commit credentials or exported Helm values containing secrets.

### Configuration

- Helm chart version: 93.1.1.
- Default scrape interval: 15 seconds.
- Prometheus retention: 7 days, with a 4 GB retention size limit.
- Prometheus persistent storage: 5 GiB.
- Grafana persistent storage: 2 GiB.
- Application metrics port: 9100.
- KEDA Prometheus metrics port: 8080.
- Project-specific Grafana dashboard: 12 panels.

Both monitoring volumes were configured with the Retain reclaim
policy in the kind test environment.

### Experimental validation

| Test | Result |
|---|---|
| Prometheus scrape targets | 27/27 healthy before scaling |
| REST API request instrumentation | 50/50 successful test requests |
| Successful conversion instrumentation | Passed |
| Failed conversion instrumentation | Passed |
| Bounded retry metrics | Three attempts recorded |
| Kafka consumer lag monitoring | Passed |
| Batch conversion experiment | 18/18 completed |
| Failed jobs during batch | 0 |
| Peak worker replicas | 3 |
| Peak concurrent conversions | 3 |
| Worker container restarts during batch | 0 |
| Status query errors during batch | 0 |
| Automatic worker scale-down after batch | 3 → 1 |

Grafana captured Kafka consumer lag, replica scaling, conversion
throughput, processing duration, HTTP latency and resource usage.

### Limitations

Application metrics are process-local and may reset when pods restart.
Prometheus counters are not a replacement for persistent job records.

Monitoring storage uses local persistent volumes and is not replicated
against physical node or disk failure.

Inaccessible control-plane scrape endpoints are disabled in the kind
configuration. These should be reconsidered for Kubespray.

The batch conversion experiment validates observability and scaling.
It is not a controlled performance benchmark.

## Chaos Mesh Evaluation

Fault-injection experiments were conducted on kind on
December 16–17, 2026.

### Installation

    helm repo add chaos-mesh https://charts.chaos-mesh.org
    helm repo update

    helm upgrade --install chaos-mesh chaos-mesh/chaos-mesh \
        --namespace chaos-mesh \
        --create-namespace \
        --version "$(cat k8s/helm/chaos-mesh-version.txt)" \
        -f k8s/helm/chaos-mesh-values.yaml \
        --wait --timeout 5m

The pinned Chaos Mesh configuration uses containerd and
the socket at /run/containerd/containerd.sock.

### Experiment runners

The experiment runners are located in tests/chaos/runner/.
Run them from the repository root with the appropriate
Python dependencies installed and API_URL configured.

Kafka selectors must match the active deployment architecture.

Legacy Kafka deployment:

    export KAFKA_POD_SELECTOR="kafka-cluster=video-conversion"

Portable Kafka deployment:

    export KAFKA_POD_SELECTOR="app=kafka-portable"

Broker-specific experiments also support explicit target
selectors and inspection broker names through environment
variables. Inspect the runner configuration before execution.

Use a dedicated test environment. Verify cluster health and
the absence of existing chaos experiments before injecting
faults. Never run these experiments against an unintended
Kubernetes context.

### Experimental results

| Experiment | Outcome | Main observation |
|---|---|---|
| Worker failure under load | Application passed | 20/20 accepted jobs completed; redelivery confirmed |
| REST API failure under load | Passed | 12/12 acknowledged jobs completed |
| Kafka broker failure under load | Passed | 20/20 jobs completed; controller and replication recovered |
| Kafka broker network partition | Failed strict acceptance criterion | 19 acknowledged jobs completed; one upload timed out |
| Worker-Kafka latency baseline | Passed | 10/10 jobs completed |
| Worker-Kafka latency injection | Passed | 10/10 jobs completed |

### Worker failure

Worker replacement and redelivery of an interrupted job were
confirmed. All 20 completed outputs passed the runner's output
checks, and the recovered target video was independently decoded.

The application-level experiment passed, although Chaos Mesh did
not report AllRecovered for the pod-kill experiment. The chaos
resource was subsequently removed.

### REST API failure

The experiment submitted 35 requests, of which 12 were
acknowledged and 23 were not accepted by the client.

All 12 acknowledged jobs completed successfully. The Kafka
message-count increase matched the number of acknowledged
submissions, and the API recovered without a reported restart
of Kafka or the worker process caused by the API outage.

The experiment demonstrates recovery after temporary API
unavailability, not uninterrupted submission availability.

### Kafka broker failure

The active controller broker was terminated under load.
Kafka elected a replacement controller and restored full
replication across all twelve job partitions.

All 20 submitted jobs completed successfully, and all 20
downloaded videos passed independent metadata and decoding
validation.

### Kafka network partition

One Kafka broker was isolated from the remaining two brokers
for 30 seconds.

The controller leadership changed and all twelve partitions
subsequently returned to full replication. No broker pod
replacement or container restart was observed.

Nineteen of twenty upload requests were acknowledged, and all
nineteen acknowledged jobs completed.

One upload timed out. An additional completed job was
identified during reconciliation. Its input checksum matched
the original test video, and the output passed independent
metadata and full video decoding validation.

The evidence strongly suggests that the timed-out submission
was processed despite the client not receiving an acknowledgement.

The experiment retains its FAILED verdict because the strict
submission acceptance criterion was not satisfied. This
demonstrates the need for submission idempotency and reliable
client-side reconciliation of ambiguous requests.

### Worker-Kafka network latency

Two matched experiments were conducted with ten identical
1280 x 720, ten-second MP4 videos, one worker replica and
one REST API replica.

The fault experiment injected 500 ms of worker-to-Kafka
network latency for two minutes.

| Metric | Baseline | Injected latency |
|---|---:|---:|
| Completed jobs | 10/10 | 10/10 |
| Valid decoded outputs | 10/10 | 10/10 |
| Failed jobs | 0 | 0 |
| Timed-out jobs | 0 | 0 |
| Mean observed latency | 141.62 s | 142.47 s |
| Mean terminal-state latency | 139.92 s | 140.94 s |
| Maximum terminal-state latency | 252.74 s | 255.49 s |

Mean terminal-state latency increased by 0.731 percent.

Both experiments passed and all twenty output videos were
independently validated. Chaos Mesh confirmed fault injection
and recovery, and the chaos resource was removed.

The results suggest that conversion and queueing time dominate
the measured completion latency for this workload. The
experiment does not establish performance under sustained
network degradation because the injected delay lasted only
two minutes.

### Limitations

- Experiments were conducted on a single physical host.
- The selected failure scenarios were evaluated once each.
- Network partition testing exposed ambiguous submission outcomes.
- Permanent storage loss and physical-host failure remain untested.
- See the separate VM results below.

## Kubespray evaluation

The lab ran four Debian 13 VMs on one KVM/libvirt host with Kubernetes
v1.36.4 and containerd 2.3.5. The control plane also hosted NFS.

| Node | Address | Role |
|---|---|---|
| video-cp1 | 192.168.124.10 | Control plane and NFS |
| video-worker1 | 192.168.124.11 | Worker and Kafka broker |
| video-worker2 | 192.168.124.12 | Worker and Kafka broker |
| video-worker3 | 192.168.124.13 | Worker and Kafka broker |

### VM setup and access

Use the Kubespray inventory for your lab. Provide a default StorageClass
and NFS client support on all workers. The lab used local-path storage
for Kafka and exported /srv/video-conversion from video-cp1.

    export KUBECONFIG="$HOME/code/cloud/kubespray/inventory/video-lab/artifacts/admin.conf"
    export API_URL="http://192.168.124.11:30080"
    kubectl config current-context
    kubectl get nodes -o wide

For a fresh deployment, distribute the application images to all workers
using a registry or containerd imports into the k8s.io namespace.
Follow the portable Kafka installation above. Set NFS_SERVER=192.168.124.10
when applying shared storage. Use the existing application manifests and
Helm instructions, skipping kind-specific image loading and TLS patches.

On an existing cluster, verify readiness and run each port forward in
a separate terminal with the same kubeconfig.

    kubectl -n video-conversion get pods,hpa,scaledobject
    curl -fsS "$API_URL/healthz"
    kubectl -n monitoring port-forward svc/monitoring-grafana 3000:80
    kubectl -n monitoring port-forward svc/monitoring-kube-prometheus-prometheus 9090:9090
    kubectl -n chaos-mesh port-forward svc/chaos-dashboard 2333:2333

Open the Scalable Video Conversion dashboard at http://localhost:3000.
During shutdown, drain the queue and stop all workers before the NFS host.

### Scaling and workload results

One fixed worker achieved 17.69 jobs/min and three achieved 41.69 jobs/min
(2.36x speedup). For the think-time comparison, five clients ran for five
minutes per setting with autoscaling enabled and zero initial lag.

| Think time | Jobs | Jobs/min | Mean E2E | p95 E2E | Peak workers |
|---|---:|---:|---:|---:|---:|
| 0 s | 167 | 31.99 | 9.18 s | 16.89 s | 3 |
| 5 s | 124 | 23.94 | 7.32 s | 13.14 s | 2 |
| 10 s | 96 | 18.41 | 6.02 s | 8.13 s | 2 |

All 387 jobs completed without timeouts or failed HTTP requests.
Rates include graceful completion. Each setting was tested once.

### Fault tolerance

Worker termination interrupted a conversion. After redelivery, all 20
jobs completed. During the API outage, 11 of 35 submissions received
acknowledgements and all 11 completed. Injected worker-to-Kafka delay
increased mean terminal latency from 92.02 to 97.86 seconds (+6.35%).

Commit 0066684 enabled producer idempotence with acks=all and a 55-second
wait for Kafka confirmation. HTTP 202 confirms submission. A 503 or client
timeout can leave the outcome uncertain. Retrying an HTTP upload can
create a separate job.

| Scenario | Passed trials | Acknowledged | Completed after reconciliation |
|---|---:|---:|---:|
| Broker failure, original | 1/3 | 58/60 | 58/60 |
| Broker failure, modified | 3/3 | 60/60 | 60/60 |
| Partition, original, 15 s timeout | 0/1 | 19/20 | 20/20 |
| Partition, modified, 15 s timeout | 0/1 | 19/20 | 20/20 |
| Partition, modified, 60 s timeout | 3/3 | 60/60 | 60/60 |

Controller placement varied. The modified broker-failure trials targeted
broker 1 while broker 0 was controller. Both 15-second partition trials
failed the acknowledgement criterion. The two unacknowledged outputs
passed full decoding. The 60-second trials showed no missing or duplicate
new Kafka IDs. Two trials each had one consumer-group monitoring timeout.

### Reproduce the partition test

Only run in a dedicated lab after checking the context, namespace,
broker readiness, zero lag and absence of active chaos experiments.
Set CHAOS_VIDEO to the path of a ten-second 720p MP4.

    export KAFKA_POD_SELECTOR=app=kafka-portable
    export KAFKA_TARGET_SELECTOR=statefulset.kubernetes.io/pod-name=kafka-broker-1
    export BROKER_CLI_POD=kafka-broker-0
    python -u -m tests.chaos.runner.run_kafka_network_partition_under_load --video "$CHAOS_VIDEO" --jobs 20 --before-partition 3 --upload-interval 2 --partition-duration 30s --job-timeout 600 --recovery-timeout 180 --upload-http-timeout 60

Omit the final option for the original 15-second client timeout.
A longer wait can also delay later submissions in this sequential test.

### Stability

- Four-hour soak, original producer (FAILED). The client recorded 4,499
  timely completions and two timeouts. Worker logs recorded 4,501 commits.
  Both timed-out outputs passed decoding. All eight scaling cycles completed.
- Fifteen-minute regression, modified producer (FAILED). All 355 jobs
  completed and 35 sampled outputs passed. Workers stayed above one replica
  between bursts. The runner could not confirm lag recovery for burst 2.
  Final lag was zero. The run was too short to assess latency drift.

## Current status

The integrated service was evaluated on kind and Kubespray in December 2026.

### Implemented and validated on kind

- End-to-end conversion verified in Docker Compose and Kubernetes; Compose worker scaling from one to three containers verified.
- Kubernetes batch tests: all 18 jobs completed, Kafka lag returned to zero, and KEDA scaled from one to three workers and back to one.
- REST API health probes, rolling updates and CPU-based HPA verified. API replicas were observed on all three kind worker nodes during scaling.
- Preliminary HTTP-only tests: 694,592 successful requests in 120 seconds through the Kubernetes Service and 567,632 successful requests in 120 seconds through Traefik, both with 16 concurrent clients using persistent connections and zero failures. Earlier tests with one connection per request encountered client socket errors consistent with source-port exhaustion. These are not controlled video upload throughput benchmarks.
- Three-broker Kafka migration, controller failover, replicated messages and consumer offsets, and end-to-end video conversion during a controlled single-broker outage verified.
- Worker recovery during active conversion, including controlled pod termination, cross-node recovery and abrupt container termination, verified. Duplicate suppression, atomic output publication, orphan cleanup on redelivery and bounded conversion retries tested.
- Portable Kafka StatefulSet installation, repeatability, full-cluster restart, message persistence and single-broker outage recovery tested in isolated kind namespaces.
- Persistent Prometheus and Grafana storage, all 27 configured scrape targets healthy before scaling, application instrumentation, Kafka lag monitoring and a 12-panel dashboard verified.
- Monitoring batch experiment: 18/18 jobs completed with no failed jobs or status query errors, three concurrent conversions and automatic scale-down to one worker.

- Seven reproducible k6 performance experiments with 6,078 successful conversions and 64,484 successful HTTP requests.
- Controlled one-worker and three-worker comparison demonstrating a 2.30x throughput speedup.
- Four-hour soak experiment with eight bursts, 4,877 completed jobs, no failures or timeouts, and no observed application container restarts.
- Chaos Mesh worker, API and Kafka broker failure experiments under load.
- Kafka network partition and recovery experiment, including investigation of an ambiguous upload acknowledgement.
- Matched baseline and worker-to-Kafka latency experiments, including independent output validation.

### Remaining work

- Review the changes, complete the report and prepare the demonstration.

### Known limitations

NFS and the single Traefik replica remain potential single points of failure. Kafka and monitoring use node-local persistent storage, and all kind nodes share one physical host. Permanent disk or host loss and forced API liveness-probe failure remain unverified. Network partition testing exposed an ambiguous upload acknowledgement. Worker processing is at-least-once, not transactionally exactly-once. Docker Compose tests predate the latest worker and monitoring changes and should be repeated.

External registry DNS inside kind may require troubleshooting; preloaded images avoid this dependency at startup.

Selected experimental results and Grafana screenshots are available
in the [experimental results directory](results/README.md).

Keep generated videos, raw deployment logs, Kafka message dumps,
credentials and host-specific backups outside Git.


## Performance Testing with k6

Performance tests are implemented in loadtest/ using k6.

### Requirements

- k6 (validated with version 2.4.0).
- A running application accessible from the load generator.
- Prometheus and Grafana for infrastructure measurements.

### Running tests

Set API_URL in the shell. The commands pass it to k6 as BASE_URL.

For Kubernetes, use the Traefik ingress address.
For Docker Compose, use http://localhost:8000.

    k6 run -e BASE_URL="$API_URL" -e VUS=5 -e DURATION=2m loadtest/upload.js
    k6 run -e BASE_URL="$API_URL" loadtest/ramping.js
    k6 run -e BASE_URL="$API_URL" loadtest/stress.js

Additional scenarios include soak.js and soak-bursts.js.

The four-hour soak experiment uses sustained background
load with eight periodic bursts:

    k6 run -e BASE_URL="$API_URL" -e VUS=2 -e DURATION_MIN=240 loadtest/soak-bursts.js

The tests use a closed workload model: each virtual user
submits a video and polls its status until completion,
failure or timeout before submitting another video.

### Client think time

The shared helper waits THINK_TIME seconds after each attempt (default 0).
POLL_INTERVAL controls status polling while a job is outstanding.
Think time contributes to iteration duration and is excluded from job latency.

    k6 run -e BASE_URL="$API_URL" -e VUS=5 -e DURATION=5m -e THINK_TIME=5 loadtest/upload.js

### Test workload

- Input: loadtest/sample.mp4
- Codec: H.264
- Resolution: 640 x 360
- Duration: 10 seconds
- File size: 68,012 bytes
- Output codec: VP9

### Experimental results on kind

Experiments conducted on December 16–17, 2026.

| Experiment | Jobs | Jobs/min | Mean latency (s) | p95 latency (s) |
|---|---:|---:|---:|---:|
| Single-user smoke test | 5 | 14.74 | 4.07 | 4.10 |
| Five-user baseline | 82 | 38.96 | 7.55 | 13.02 |
| Ramping to 15 VUs | 302 | 37.48 | 12.25 | 35.17 |
| Stress to 25 VUs | 605 | 40.27 | 22.65 | 54.19 |
| One fixed worker | 66 | 19.02 | 29.46 | 32.17 |
| Three fixed workers | 141 | 43.77 | 13.24 | 31.12 |
| Four-hour soak with bursts | 4,877 | 20.31 | 6.33 | 7.09 |

Across these seven experiments:

- 6,078 successful video conversions.
- 64,484 successful HTTP requests.
- Zero failed jobs.
- Zero timed-out jobs.
- Zero interrupted iterations.
- All configured k6 thresholds passed.

### Four-hour soak experiment

Conducted on December 17, 2026, using the same 640 x 360,
10-second MP4 input as the preceding k6 experiments.

Configuration:

- Continuous workload: two virtual users.
- Eight bursts of 20 jobs each.
- Six additional virtual users per burst.
- First burst after five minutes, followed by 30-minute intervals.
- Normal worker and REST API autoscaling enabled.
- No injected faults.

| Metric | Result |
|---|---:|
| Runtime | 4 h 00 m 05 s |
| Completed jobs | 4,877 |
| Completed burst jobs | 160/160 |
| Successful HTTP requests | 40,347 |
| Failed HTTP requests | 0 |
| Failed jobs | 0 |
| Timed-out jobs | 0 |
| Interrupted iterations | 0 |
| Mean end-to-end latency | 6.33 s |
| p95 end-to-end latency | 7.09 s |
| HTTP p95 latency | 32 ms |
| Upload p95 latency | 38 ms |
| Mean throughput | 20.31 jobs/min |
| Peak Kafka consumer lag | 8 |
| Peak worker replicas | 3 |
| Peak concurrent conversions | 3 |
| Observed worker container restarts | 0 |
| Approximate shared storage growth | 0.7 GiB |

All configured thresholds passed. Worker replicas repeatedly
increased and decreased in response to the bursts, while
the REST API remained at one replica.

The measured rolling mean conversion duration remained
between 2.88 and 3.95 seconds. Consumer lag did not accumulate
progressively, and the system returned to its idle state
after testing.

Historical Prometheus measurements covered the full experiment
at 15-second evaluation intervals, including 17 distinct
worker pods. No container restart increases were observed
for the workers, Kafka brokers or REST API.

The experiment provides evidence of sustained stability and
repeated elastic scaling on kind. It does not establish
indefinite stability or prove the absence of memory leaks.

### Controlled horizontal scaling comparison

Both configurations used ten virtual users, the same input
video and a three-minute load duration.

Throughput includes the graceful termination period.

| Metric | Result |
|---|---:|
| Throughput speedup | 2.30x |
| Scaling efficiency | 76.7% |
| Mean end-to-end latency reduction | 55.0% |

Worker replica counts were controlled using KEDA minimum
and maximum replica limits. The three-worker configuration
was independently verified using historical Prometheus metrics.

Normal autoscaling limits were restored after testing.

### Limitations

- One trial per controlled worker configuration.
- All kind nodes share one physical host.
- Closed-loop workloads do not impose a fixed arrival rate.
- Different workload profiles are not controlled comparisons.
- Long-duration stability was evaluated in one four-hour
  soak experiment with periodic bursts.
- Stability beyond four hours and independent repetitions
  remain unverified.
- See [Kubespray evaluation](#kubespray-evaluation) for VM results.
- Successful job completion does not independently verify every
  output video's integrity.
