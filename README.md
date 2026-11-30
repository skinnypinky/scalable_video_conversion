Running locally

Requires Python 3, Docker and FFmpeg. Run all commands from the project root.

Set up the Python environment:

python3 -m venv .venv
source .venv/bin/activate
pip install -r worker/requirements.txt

Generate a test video or place an existing MP4 in the input directory:

mkdir -p tests/videos/{input,output,status}

ffmpeg -f lavfi \
    -i testsrc2=size=1280x720:rate=30 \
    -t 10 \
    -c:v libx264 \
    -pix_fmt yuv420p \
    tests/videos/input/input.mp4

Start Kafka:

docker run -d --name kafka -p 9092:9092 apache/kafka:4.1.2

If the container already exists, use docker start kafka instead.

Create the topic:

docker exec kafka /opt/kafka/bin/kafka-topics.sh \
    --create --if-not-exists \
    --topic video-jobs \
    --bootstrap-server localhost:9092 \
    --partitions 12 \
    --replication-factor 1

Start a worker:

python worker/consumer.py

Submit a conversion job from another terminal:

source .venv/bin/activate
python tests/producer.py

Multiple workers can be started in separate terminals. To submit multiple jobs:

for i in {1..12}; do
    python tests/producer.py
done

Input videos, converted videos and job statuses are stored in:

tests/videos/
├── input/
├── output/
└── status/

Running the worker in Docker

Build the worker image:

docker build -t video-worker:local ./worker

With the local Kafka broker running, start the container instead of the local Python worker:

docker run --rm \
    --name video-worker \
    --network host \
    -v "$PWD/tests/videos:/app/tests/videos" \
    video-worker:local

Submit jobs using python tests/producer.py as before.

The Kafka broker address can be configured through the KAFKA_BOOTSTRAP_SERVERS environment variable. Host networking is used for local development.

Running on Kubernetes

Requires a running Kubernetes cluster. The following instructions use a local kind cluster named demo1.

Build and load the worker image:

docker build -t video-worker:local ./worker
kind load docker-image video-worker:local --name demo1

Create the namespace and deploy the services:

kubectl config use-context kind-demo1
kubectl create namespace video-conversion
kubectl config set-context --current --namespace=video-conversion

kubectl apply -f k8s/kafka.yaml
kubectl apply -f k8s/storage.yaml
kubectl apply -f k8s/worker.yaml

kubectl get pods
kubectl get pvc

Skip namespace creation if it already exists.

Once the pods are running, create the Kafka topic:

kubectl exec deployment/kafka -- \
    /opt/kafka/bin/kafka-topics.sh \
    --create --if-not-exists \
    --topic video-jobs \
    --bootstrap-server kafka:9092 \
    --partitions 12 \
    --replication-factor 1

Copy the test video into the worker's persistent volume:

POD=$(kubectl get pods -l app=ffmpeg-worker \
    -o jsonpath='{.items[0].metadata.name}')

kubectl exec "$POD" -- mkdir -p \
    /app/tests/videos/{input,output,status}

kubectl cp tests/videos/input/input.mp4 \
    "$POD:/app/tests/videos/input/input.mp4"

Submit a conversion job:

JOB_ID=$(cat /proc/sys/kernel/random/uuid)

printf '{"job_id":"%s","input_path":"tests/videos/input/input.mp4","output_path":"tests/videos/output/%s.webm"}\n' \
    "$JOB_ID" "$JOB_ID" | \
    kubectl exec -i deployment/kafka -- \
    /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server kafka:9092 \
    --topic video-jobs

Monitor the worker:

kubectl logs -f deployment/ffmpeg-worker

Check job status from the terminal where JOB_ID was defined:

kubectl exec deployment/ffmpeg-worker -- \
    cat "/app/tests/videos/status/$JOB_ID.json"

### Running the REST API

Install the API dependencies in a separate virtual environment:

```bash
python3 -m venv restservice/.venv
source restservice/.venv/bin/activate
pip install -r restservice/requirements.txt
```

With Kafka and a worker running, start the API from the project root:

```bash
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
    python -m uvicorn restservice.apiservice:app \
    --host 0.0.0.0 --port 8000
```

Available endpoints:

| Method | Endpoint | Description |
|---|---|---|
| POST | `/upload` | Submit a video |
| GET | `/status/{job_id}` | Retrieve job status |
| GET | `/get/{job_id}` | Download converted video |

Interactive API documentation is available at http://localhost:8000/docs.

The complete upload, conversion, status retrieval and download pipeline has been tested successfully locally.
