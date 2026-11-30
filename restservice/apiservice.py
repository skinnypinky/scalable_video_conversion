import json
import uuid
import os
from pathlib import Path
from datetime import datetime, timezone
from contextlib import asynccontextmanager

from fastapi import FastAPI, UploadFile, File, HTTPException
from aiokafka import AIOKafkaProducer

UPLOAD_DIR = Path("uploads")
UPLOAD_DIR.mkdir(exist_ok=True)

KAFKA_TOPIC = "video-jobs"

producer = None

app = FastAPI()

@app.get("/")
def read_root():
    return {"Hello": "World"}


@asynccontextmanager
async def lifespan(app: FastAPI):
    global producer

    producer = AIOKafkaProducer(
        bootstrap_servers=os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS",
            "kafka:9092"
        ),
        value_serializer=lambda value: json.dumps(value).encode("utf-8")
    )

    await producer.start()

    try:
        yield
    finally:
        await producer.stop()


app = FastAPI(
    title="Video Conversion Service",
    lifespan=lifespan
)

@app.get("/health")
async def health():
    return {"status": "healthy"}

@app.post("/upload")
async def upload_video(file: UploadFile = File(...)):

    if not file.filename:
        raise HTTPException(400, "Missing filename")

    # Generate a unique job ID
    job_id = str(uuid.uuid4())

    # Read video into memory
    video_data = await file.read()

    # Create a conversion job
    job = {
        "job_id": job_id,
        "filename": file.filename,
        "video": video_data.hex(),
        "status": "queued",
        "created_at": datetime.now(timezone.utc).isoformat()
    }

    # Publish job to Kafka
    try:
        await producer.send_and_wait(
            KAFKA_TOPIC,
            job,
            key=job_id.encode("utf-8")
        )
    except Exception:
        file_path.unlink(missing_ok=True)
        raise HTTPException(
            status_code=503,
            detail="Could not submit video conversion job"
        )

    return {
        "job_id": job_id,
        "status": "queued",
        "message": "Video uploaded and job submitted"
    }
