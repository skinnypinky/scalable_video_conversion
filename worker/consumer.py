import fcntl
import json
import os
import signal
import subprocess
import time
from pathlib import Path

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition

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
            print(f"Job already failed: {job_id}", flush=True)
            return "FAILED"

        if (
            status
            and status.get("status") == "COMPLETED"
            and output.is_file()
            and output.stat().st_size > 0
        ):
            print(f"Job already completed: {job_id}", flush=True)
            return "COMPLETED"

        print(f"Processing job: {job_id}", flush=True)

        update_status(job_id, "PROCESSING", failures)

        try:
            convert_video(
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
                return "FAILED"

            update_status(job_id, "PENDING", failures)
            return None

        update_status(job_id, "COMPLETED", failures)
        return "COMPLETED"


try:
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
