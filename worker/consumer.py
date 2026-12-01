import fcntl
import json
import os
import signal
import subprocess
import time
from pathlib import Path

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition

from prometheus_client import Counter, Gauge, Histogram, start_http_server

from converter import convert_video
from status import STATUS_DIR, read_status, update_status


def handle_shutdown(signum, frame):
    raise KeyboardInterrupt


signal.signal(signal.SIGTERM, handle_shutdown)
signal.signal(signal.SIGINT, handle_shutdown)


consumer = Consumer({
    "bootstrap.servers": os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        "localhost:9092"
    ),
    "group.id": "ffmpeg-workers",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
    "enable.auto.offset.store": False,
    "max.poll.interval.ms": 900000
})


MAX_FAILURES = 3

JOBS_COMPLETED = Counter(
    "video_worker_jobs_completed_total",
    "Jobs newly marked as completed"
)

JOBS_FAILED = Counter(
    "video_worker_jobs_failed_total",
    "Jobs newly marked as permanently failed"
)

CONVERSION_FAILURES = Counter(
    "video_worker_conversion_failures_total",
    "Failed FFmpeg conversion attempts"
)

DUPLICATE_JOBS = Counter(
    "video_worker_duplicate_jobs_total",
    "Previously finished jobs skipped on redelivery"
)

ACTIVE_CONVERSIONS = Gauge(
    "video_worker_active_conversions",
    "Currently active FFmpeg conversions"
)

CONVERSION_DURATION = Histogram(
    "video_worker_conversion_duration_seconds",
    "Duration of conversion attempts in seconds",
    ["outcome"],
    buckets=(1, 2, 5, 10, 15, 20, 30, 45,
             60, 90, 120, 180, 300, 600)
)

for outcome in ("success", "failure", "interrupted"):
    CONVERSION_DURATION.labels(outcome)


def measured_conversion(input_path, output_path):
    started = time.perf_counter()
    outcome = "interrupted"

    with ACTIVE_CONVERSIONS.track_inprogress():
        try:
            convert_video(input_path, output_path)
            outcome = "success"
        except (subprocess.CalledProcessError,
                subprocess.TimeoutExpired):
            outcome = "failure"
            CONVERSION_FAILURES.inc()
            raise
        finally:
            CONVERSION_DURATION.labels(outcome).observe(
                time.perf_counter() - started
            )


def process_job(job):
    job_id = job["job_id"]
    output = Path(job["output_path"])

    lock_dir = STATUS_DIR / "locks"
    lock_dir.mkdir(parents=True, exist_ok=True)

    lock_path = lock_dir / f"{job_id}.lock"

    with lock_path.open("a") as lock:
        deadline = time.monotonic() + 60

        while True:
            try:
                fcntl.flock(
                    lock.fileno(),
                    fcntl.LOCK_EX | fcntl.LOCK_NB
                )
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise RuntimeError(f"Job lock timeout: {job_id}")
                time.sleep(1)

        for temporary in output.parent.glob(
            f".{output.stem}.*.tmp{output.suffix}"
        ):
            temporary.unlink(missing_ok=True)
            print(f"Removed orphaned file: {temporary}", flush=True)

        status = read_status(job_id)
        failures = (status or {}).get("conversion_failures", 0)

        if status and status.get("status") == "FAILED":
            DUPLICATE_JOBS.inc()
            print(f"Job already failed: {job_id}", flush=True)
            return "FAILED"

        if (
            status
            and status.get("status") == "COMPLETED"
            and output.is_file()
            and output.stat().st_size > 0
        ):
            DUPLICATE_JOBS.inc()
            print(f"Job already completed: {job_id}", flush=True)
            return "COMPLETED"

        print(f"Processing job: {job_id}", flush=True)

        update_status(job_id, "PROCESSING", failures)

        try:
            measured_conversion(
                job["input_path"],
                job["output_path"]
            )
        except (subprocess.CalledProcessError,
                subprocess.TimeoutExpired) as error:
            failures += 1

            print(
                f"Conversion failure {failures}/{MAX_FAILURES}: "
                f"{job_id}: {error}",
                flush=True
            )

            if failures >= MAX_FAILURES:
                update_status(job_id, "FAILED", failures)
                JOBS_FAILED.inc()
                return "FAILED"

            update_status(job_id, "PENDING", failures)
            return None

        update_status(job_id, "COMPLETED", failures)
        JOBS_COMPLETED.inc()
        return "COMPLETED"


try:
    start_http_server(9100)
    print("Prometheus metrics listening on port 9100", flush=True)

    consumer.subscribe(["video-jobs"])

    print("Worker started. Waiting for jobs...", flush=True)

    while True:
        message = consumer.poll(1.0)

        if message is None:
            continue

        if message.error():
            error = message.error()

            if error.fatal() or error.code() == KafkaError._MAX_POLL_EXCEEDED:
                raise KafkaException(error)

            print(f"Kafka warning: {error}", flush=True)
            continue

        job = json.loads(message.value())

        result = process_job(job)

        if result is None:
            time.sleep(2)

            consumer.seek(TopicPartition(
                message.topic(),
                message.partition(),
                message.offset()
            ))

            continue

        committed = consumer.commit(
            message=message,
            asynchronous=False
        )

        if not committed:
            raise RuntimeError("No offset commit confirmation")

        for partition in committed:
            if partition.error is not None:
                raise KafkaException(partition.error)

        print(
            f"{result} and committed job: {job['job_id']}",
            flush=True
        )

except KeyboardInterrupt:
    print("Worker shutting down...", flush=True)

finally:
    consumer.close()
