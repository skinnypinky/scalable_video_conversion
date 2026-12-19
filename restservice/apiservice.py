import json
import asyncio
import logging
import uuid
import os
import time
from pathlib import Path
from datetime import datetime, timezone
from contextlib import asynccontextmanager

from fastapi import FastAPI, UploadFile, File, HTTPException
from fastapi.responses import FileResponse
from aiokafka import AIOKafkaProducer
from prometheus_client import Counter, Histogram, start_http_server

DATA_DIR = Path("tests/videos")
INPUT_DIR = DATA_DIR / "input"
OUTPUT_DIR = DATA_DIR / "output"
STATUS_DIR = DATA_DIR / "status"

for directory in (INPUT_DIR, OUTPUT_DIR, STATUS_DIR):
    directory.mkdir(parents=True, exist_ok=True)

KAFKA_TOPIC = "video-jobs"

producer = None
logger = logging.getLogger(__name__)

HTTP_REQUESTS = Counter(
    "video_api_http_requests_total",
    "HTTP requests handled by the video conversion API",
    ["method", "route", "status"]
)

HTTP_DURATION = Histogram(
    "video_api_http_request_duration_seconds",
    "HTTP request duration in seconds",
    ["method", "route"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25,
             0.5, 1, 2.5, 5, 10, 30, 60, 120)
)

JOBS_SUBMITTED = Counter(
    "video_api_jobs_submitted_total",
    "Conversion jobs acknowledged by Kafka"
)

JOB_SUBMISSION_ERRORS = Counter(
    "video_api_job_submission_errors_total",
    "Job submissions not confirmed by Kafka"
)


class MetricsMiddleware:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope["path"] == "/healthz":
            await self.app(scope, receive, send)
            return

        started = time.perf_counter()
        status = 500

        async def send_wrapper(message):
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
            await send(message)

        try:
            await self.app(scope, receive, send_wrapper)
        finally:
            route = getattr(scope.get("route"), "path", "unmatched")
            method = scope["method"]

            if method not in (
                "GET", "POST", "PUT", "DELETE", "PATCH",
                "HEAD", "OPTIONS"
            ):
                method = "OTHER"

            HTTP_REQUESTS.labels(
                method, route, str(status)
            ).inc()

            HTTP_DURATION.labels(
                method, route
            ).observe(time.perf_counter() - started)



@asynccontextmanager
async def lifespan(app: FastAPI):
    global producer

    producer = AIOKafkaProducer(
        bootstrap_servers=os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS",
            "localhost:9092"
        ),
        acks="all",
        enable_idempotence=True,
        value_serializer=lambda value: json.dumps(value).encode("utf-8")
    )

    await producer.start()

    try:
        metrics_server, metrics_thread = start_http_server(9100)

        try:
            yield
        finally:
            metrics_server.shutdown()
            metrics_server.server_close()
            metrics_thread.join()
    finally:
        await producer.stop()


app = FastAPI(
    title="Video Conversion Service",
    lifespan=lifespan
)

@app.get("/health")
async def health():
    return {"status": "healthy"}

app.add_middleware(MetricsMiddleware)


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
        await asyncio.wait_for(
            producer.send_and_wait(
                KAFKA_TOPIC,
                job,
                key=job_id.encode("utf-8")
            ),
            timeout=55.0
        )
    except Exception:
        logger.exception(
            "Could not confirm submission of job %s", job_id
        )
        JOB_SUBMISSION_ERRORS.inc()

        raise HTTPException(
            status_code=503,
            detail={
                "message": "Could not confirm job submission",
                "job_id": job_id
            }
        )

    JOBS_SUBMITTED.inc()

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
