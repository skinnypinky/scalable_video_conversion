import json
import uuid
from confluent_kafka import Producer

producer = Producer({
    "bootstrap.servers": "localhost:9092"
})

job_id = str(uuid.uuid4())


job = {
    "job_id": job_id,
    "input_path": "tests/videos/input/input.mp4",
    "output_path": f"tests/videos/output/{job_id}.webm"
}



def delivery_report(error, message):
    if error:
        raise RuntimeError(error)

    print(f"Job submitted: {job_id}")
    print(f"Partition: {message.partition()}")


producer.produce(
    topic="video-jobs",
    key=job_id,
    value=json.dumps(job),
    callback=delivery_report
)

if producer.flush(10) != 0:
    raise RuntimeError("Job delivery timed out")

