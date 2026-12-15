
import json
import os
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import requests

NAMESPACE = "video-conversion"
CHAOS_NAMESPACE = "chaos-mesh"
CHAOS_NAME = "worker-kafka-delay"

BASE_URL = os.getenv("BASE_URL", "http://localhost:8001")
VIDEO = Path(os.getenv("VIDEO", "tests/videos/input/input.mp4"))
JOBS = int(os.getenv("JOBS", "10"))

MANIFEST = Path("chaos/network-worker-kafka-delay.yaml")

TIMESTAMP = datetime.now().strftime("%Y%m%d-%H%M%S")
RESULT_DIR = Path("tests/chaos/results") / (
    f"{TIMESTAMP}-worker-kafka-delay"
)
RESULT_DIR.mkdir(parents=True, exist_ok=True)

results = {
    "experiment": "worker-kafka-delay",
    "started_at": datetime.now(timezone.utc).isoformat(),
    "jobs": [],
    "assertions": {},
}


def log(message):
    print(f"[{datetime.now().astimezone().isoformat()}] {message}",
          flush=True)


def kubectl(*args, output=None):
    command = ["kubectl", *args]

    if output:
        with open(RESULT_DIR / output, "w") as file:
            subprocess.run(command, stdout=file, stderr=subprocess.STDOUT)
    else:
        subprocess.run(command, check=True)


def snapshot(label):
    kubectl("get", "pods", "-n", NAMESPACE, "-o", "wide",
            output=f"{label}-pods.txt")
    kubectl("get", "hpa", "-n", NAMESPACE,
            output=f"{label}-hpa.txt")


def chaos_condition(condition, timeout):
    log(f"Waiting for {condition}")

    deadline = time.monotonic() + timeout

    while time.monotonic() < deadline:
        response = subprocess.run(
            [
                "kubectl", "get", "networkchaos", CHAOS_NAME,
                "-n", CHAOS_NAMESPACE, "-o", "json"
            ],
            capture_output=True,
            text=True,
        )

        if response.returncode != 0:
            time.sleep(2)
            continue

        obj = json.loads(response.stdout)

        conditions = obj.get("status", {}).get("conditions", [])

        if any(c["type"] == condition and c["status"] == "True"
               for c in conditions):
            log(f"{condition}=True")
            return True

        time.sleep(2)

    return False


def submit_jobs():
    for index in range(JOBS):
        log(f"Submitting job {index + 1}/{JOBS}")

        submitted_at = time.monotonic()
        submitted_wall = datetime.now(timezone.utc).isoformat()

        try:
            with VIDEO.open("rb") as video:
                response = requests.post(
                    f"{BASE_URL}/upload",
                    files={"file": (VIDEO.name, video, "video/mp4")},
                    timeout=60,
                )

            response.raise_for_status()
            body = response.json()

            job = {
                "job_id": body["job_id"],
                "initial_status": body.get("status"),
                "http_status": response.status_code,
                "submitted_at": submitted_wall,
                "submitted_monotonic": submitted_at,
                "final_status": None,
                "completed_at": None,
                "duration_seconds": None,
                "error": None,
            }

            results["jobs"].append(job)

        except Exception as exc:
            log(f"Upload failed: {exc}")
            results["jobs"].append({
                "job_id": None,
                "http_status": None,
                "final_status": "UPLOAD_FAILED",
                "error": str(exc),
            })


def poll_jobs(timeout=900, interval=3):
    log("Waiting for all jobs to reach terminal states")

    deadline = time.monotonic() + timeout

    while time.monotonic() < deadline:
        pending = 0

        for job in results["jobs"]:
            if not job.get("job_id") or job.get("final_status"):
                continue

            try:
                response = requests.get(
                    f"{BASE_URL}/status/{job['job_id']}",
                    timeout=10,
                )

                response.raise_for_status()
                body = response.json()
                status = body["status"]

                if status in ("COMPLETED", "FAILED"):
                    job["final_status"] = status
                    job["completed_at"] = (
                        datetime.now(timezone.utc).isoformat()
                    )
                    job["duration_seconds"] = round(
                        time.monotonic() -
                        job["submitted_monotonic"], 2
                    )
                    log(
                        f"Job {job['job_id']}: {status} "
                        f"({job['duration_seconds']} seconds)"
                    )
                else:
                    pending += 1

            except requests.RequestException as exc:
                pending += 1
                job["last_poll_error"] = str(exc)

        if pending == 0:
            break

        time.sleep(interval)

    for job in results["jobs"]:
        if job.get("job_id") and not job.get("final_status"):
            job["final_status"] = "TIMEOUT"

def cleanup_existing_chaos():
    log("Checking for existing NetworkChaos experiment")

    subprocess.run(
        [
            "kubectl", "delete", "networkchaos", CHAOS_NAME,
            "-n", CHAOS_NAMESPACE,
            "--ignore-not-found=true",
            "--wait=true",
            "--timeout=120s",
        ],
        check=True,
    )

    log("Previous experiment removed")

def main():
    if not VIDEO.is_file():
        raise FileNotFoundError(VIDEO)

    if not MANIFEST.is_file():
        raise FileNotFoundError(MANIFEST)

    cleanup_existing_chaos()

    log(f"Results: {RESULT_DIR}")

    snapshot("before")

    log("Applying Chaos Mesh experiment")
    kubectl("apply", "-f", str(MANIFEST))

    if not chaos_condition("AllInjected", 90):
        raise RuntimeError("Chaos injection did not succeed")

    snapshot("during")

    submit_jobs()
    snapshot("after-upload")

    poll_jobs()

    recovered = chaos_condition("AllRecovered", 240)

    snapshot("final")

    kubectl(
        "logs", "deployment/ffmpeg-worker",
        "-n", NAMESPACE, "--all-pods=true", "--since=30m",
        output="worker-logs.txt",
    )

    successful = sum(
        j.get("final_status") == "COMPLETED"
        for j in results["jobs"]
    )
    failed = sum(
        j.get("final_status") in ("FAILED", "UPLOAD_FAILED")
        for j in results["jobs"]
    )
    timed_out = sum(
        j.get("final_status") == "TIMEOUT"
        for j in results["jobs"]
    )

    results["summary"] = {
        "submitted": len(results["jobs"]),
        "completed": successful,
        "failed": failed,
        "timed_out": timed_out,
        "average_duration_seconds": (
            round(
                sum(
                    j["duration_seconds"]
                    for j in results["jobs"]
                    if j.get("duration_seconds") is not None
                ) / successful, 2
            ) if successful else None
        ),
    }

    results["assertions"] = {
        "all_uploads_accepted": (
            len(results["jobs"]) == JOBS and
            all(j.get("http_status") == 202 for j in results["jobs"])
        ),
        "all_jobs_completed": successful == JOBS,
        "no_failed_jobs": failed == 0,
        "no_timed_out_jobs": timed_out == 0,
        "network_recovered": recovered,
    }

    results["passed"] = all(results["assertions"].values())
    results["finished_at"] = datetime.now(timezone.utc).isoformat()

    for job in results["jobs"]:
        job.pop("submitted_monotonic", None)

    with open(RESULT_DIR / "result.json", "w") as file:
        json.dump(results, file, indent=2)

    log("Experiment summary:")
    print(json.dumps(results["summary"], indent=2))
    print(json.dumps(results["assertions"], indent=2))

    log(f"Overall result: {'PASS' if results['passed'] else 'FAIL'}")
    log(f"Results saved in {RESULT_DIR}")

    return 0 if results["passed"] else 1

if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        log(f"Experiment error: {exc}")
        sys.exit(1)
