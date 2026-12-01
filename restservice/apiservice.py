import json
import uuid
import os
from pathlib import Path
from datetime import datetime, timezone
from contextlib import asynccontextmanager

from fastapi import FastAPI, UploadFile, File, HTTPException
from fastapi.responses import FileResponse
from aiokafka import AIOKafkaProducer

DATA_DIR = Path("tests/videos")
INPUT_DIR = DATA_DIR / "input"
OUTPUT_DIR = DATA_DIR / "output"
STATUS_DIR = DATA_DIR / "status"

for directory in (INPUT_DIR, OUTPUT_DIR, STATUS_DIR):
    directory.mkdir(parents=True, exist_ok=True)

KAFKA_TOPIC = "video-jobs"

producer = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global producer

    producer = AIOKafkaProducer(
        bootstrap_servers=os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS",
            "localhost:9092"
        ),
        acks="all",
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


@app.get("/")
def read_root():
    return {"service": "Video Conversion Service"}


@app.post("/upload", status_code=202)
async def upload_video(file: UploadFile = File(...)):
    if not file.filename:
        raise HTTPException(400, "Missing filename")

    job_id = str(uuid.uuid4())

    input_path = INPUT_DIR / f"{job_id}.mp4"
    output_path = OUTPUT_DIR / f"{job_id}.webm"

    # Store the uploaded video
    temp_path = input_path.with_suffix(".tmp")

    try:
        with temp_path.open("wb") as buffer:
            while chunk := await file.read(1024 * 1024):
                buffer.write(chunk)

        os.replace(temp_path, input_path)
    finally:
        temp_path.unlink(missing_ok=True)

    # Create initial job status
    status = {
        "job_id": job_id,
        "status": "PENDING",
        "updated_at": datetime.now(timezone.utc).isoformat()
    }

    status_path = STATUS_DIR / f"{job_id}.json"
    temp_status = STATUS_DIR / f"{job_id}.tmp"

    temp_status.write_text(json.dumps(status, indent=4))
    os.replace(temp_status, status_path)

    # Submit job metadata to Kafka
    job = {
        "job_id": job_id,
        "input_path": str(input_path),
        "output_path": str(output_path)
    }

    try:
        await producer.send_and_wait(
            KAFKA_TOPIC,
            job,
            key=job_id.encode("utf-8")
        )
    except Exception:
        raise HTTPException(
            status_code=503,
            detail={
                "message": "Could not confirm job submission",
                "job_id": job_id
            }
        )

    return {
        "job_id": job_id,
        "status": "PENDING"
    }


@app.get("/status/{job_id}")
def get_status(job_id: uuid.UUID):
    status_path = STATUS_DIR / f"{job_id}.json"

    if not status_path.exists():
        raise HTTPException(404, "Job not found")

    return json.loads(status_path.read_text())


@app.get("/get/{job_id}")
def get_video(job_id: uuid.UUID):
    status = get_status(job_id)

    if status["status"] != "COMPLETED":
        raise HTTPException(409, "Conversion not completed")

    output_path = OUTPUT_DIR / f"{job_id}.webm"

    if not output_path.exists():
        raise HTTPException(404, "Converted video not found")

    return FileResponse(
        output_path,
        media_type="video/webm",
        filename=f"{job_id}.webm"
    )

@app.get("/healthz", include_in_schema=False)
async def healthz():
    return {"status": "ok"}
