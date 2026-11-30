import json
from confluent_kafka import Consumer
from converter import convert_video

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "ffmpeg-workers",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
    "max.poll.interval.ms": 900000
})

consumer.subscribe(["video-jobs"])

print("Worker started. Waiting for jobs...")

try:
    while True:
        message = consumer.poll(1.0)

        if message is None:
            continue

        if message.error():
            raise RuntimeError(message.error())

        job = json.loads(message.value())

        print(f"Processing job: {job['job_id']}")

        convert_video(
            job["input_path"],
            job["output_path"]
        )

        consumer.commit(
            message=message,
            asynchronous=False
        )

        print(f"Completed job: {job['job_id']}")

except KeyboardInterrupt:
    print("Worker shutting down...")

finally:
    consumer.close()

