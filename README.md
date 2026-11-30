# scalable_video_conversion
edit

install dependencies
pip install -r worker/requirements.txt

Generate video example:

ffmpeg -f lavfi \
    -i testsrc2=size=1920x1080:rate=30 \
    -t 60 \
    -c:v libx264 \
    -pix_fmt yuv420p \
    tests/videos/test_1080p_60s.mp4

Kafka producer, consumer and FFmpeg conversion worker are implemented. Multiple workers can process conversion jobs concurrently, and interrupted jobs are recovered by another worker since Kafka offsets are only committed after successful conversion.

Videos are converted from MP4 to WebM.

Running locally

Requires Docker, Python 3 and FFmpeg.

Start Kafka:

docker run -d --name kafka -p 9092:9092 apache/kafka:4.1.2

Create the topic:

docker exec kafka /opt/kafka/bin/kafka-topics.sh \
    --create --if-not-exists \
    --topic video-jobs \
    --bootstrap-server localhost:9092 \
    --partitions 12 \
    --replication-factor 1

Set up the Python environment:

python3 -m venv .venv
source .venv/bin/activate
pip install -r worker/requirements.txt

Place a test video at tests/videos/input/input.mp4.

Start a worker:

python worker/consumer.py

Submit a job from another terminal with the virtual environment activated:

python tests/producer.py

Converted videos are saved in tests/videos/output/. Multiple workers can be started in separate terminals.

The current implementation has been tested locally using three concurrent workers and a batch of 12 conversion jobs. Controlled worker interruption and subsequent job recovery have also been verified.

Job statuses are stored as JSON files in `tests/videos/status/`. Workers update the status from `PROCESSING` to `COMPLETED` after successful conversion.

The FFmpeg worker is also containerized using Docker. The Kafka broker address can be configured through the `KAFKA_BOOTSTRAP_SERVERS` environment variable.

## Running the worker in Docker

Build the worker image:

```bash
docker build -t video-worker:local ./worker
```

Start the worker:

```bash
docker run --rm \
    --name video-worker \
    --network host \
    -v "$PWD/tests/videos:/app/tests/videos" \
    video-worker:local
```

Submit jobs using the existing test producer:

```bash
python tests/producer.py
```

Input videos, converted videos and job statuses are stored in the mounted directory. Host networking is used for local development.
