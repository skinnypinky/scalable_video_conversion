
import argparse
import json
import subprocess
import time
from datetime import datetime
from pathlib import Path

import requests

from tests.config import API_URL, CHAOS_NAMESPACE, RESULTS_DIR

NAMESPACE = "video-conversion"
BROKER = "kafka-broker-1"
CHAOS_NAME = "kafka-broker-kill"

MANIFEST = Path("tests/chaos/manifests/kafka-broker-kill.yaml")

TOTAL_JOBS = 20
UPLOAD_INTERVAL = 2
JOBS_BEFORE_FAILURE = 3

STATUS_POLL_INTERVAL = 2
JOB_TIMEOUT = 900
BROKER_TIMEOUT = 180


def timestamp():
    return datetime.now().astimezone().isoformat()


def kubectl(args, timeout=30):
    return subprocess.run(
        ["kubectl", *args],
        capture_output=True,
        text=True,
        timeout=timeout,
    )


def get_broker():
    result = kubectl([
        "get", "pod", BROKER,
        "-n", NAMESPACE,
        "-o", "json",
    ])

    if result.returncode != 0:
        return None

    pod = json.loads(result.stdout)
    ready = any(
        c["type"] == "Ready" and c["status"] == "True"
        for c in pod.get("status", {}).get("conditions", [])
    )

    return {
        "uid": pod["metadata"]["uid"],
        "ready": ready,
    }


def wait_for_chaos_injection(timeout=30):
    deadline = time.monotonic() + timeout

    while time.monotonic() < deadline:
        result = kubectl([
            "get", "podchaos", CHAOS_NAME,
            "-n", CHAOS_NAMESPACE,
            "-o", "json",
        ])

        if result.returncode == 0:
            resource = json.loads(result.stdout)
            conditions = resource.get("status", {}).get(
                "conditions", []
            )

            for condition in conditions:
                if (
                    condition.get("type") == "AllInjected"
                    and condition.get("status") == "True"
                ):
                    return True

        time.sleep(1)

    return False


def wait_for_broker_replacement(original_uid):
    deadline = time.monotonic() + BROKER_TIMEOUT

    while time.monotonic() < deadline:
        broker = get_broker()

        if (
            broker
            and broker["uid"] != original_uid
            and broker["ready"]
        ):
            return {
                "recovered": True,
                "pod_uid": broker["uid"],
                "recovered_at": timestamp(),
            }

        time.sleep(1)

    return {
        "recovered": False,
        "pod": get_broker(),
        "recovered_at": timestamp(),
    }


def check_api():
    response = requests.get(
        f"{API_URL}/health",
        timeout=10,
    )
    response.raise_for_status()


def upload_video(video_path, job_number, phase):
    started = time.monotonic()
    record = {
        "job_number": job_number,
        "phase": phase,
        "started_at": timestamp(),
    }

    try:
        with open(video_path, "rb") as video:
            response = requests.post(
                f"{API_URL}/upload",
                files={"file": (video_path.name, video)},
                timeout=120,
            )

        record["http_status"] = response.status_code
        record["response_time_seconds"] = round(
            time.monotonic() - started, 3
        )

        try:
            body = response.json()
        except ValueError:
            body = {"response_text": response.text[:1000]}

        record["response"] = body

        if response.status_code == 202:
            record["accepted"] = True
            record["job_id"] = body.get("job_id")
        else:
            record["accepted"] = False

    except requests.RequestException as exc:
        record["accepted"] = False
        record["error"] = str(exc)
        record["response_time_seconds"] = round(
            time.monotonic() - started, 3
        )

    record["finished_at"] = timestamp()
    return record


def poll_jobs(jobs):
    deadline = time.monotonic() + JOB_TIMEOUT
    pending = {
        job["job_id"]: job
        for job in jobs
        if job.get("accepted") and job.get("job_id")
    }

    while pending and time.monotonic() < deadline:
        for job_id, job in list(pending.items()):
            try:
                response = requests.get(
                    f"{API_URL}/status/{job_id}",
                    timeout=10,
                )

                if response.status_code == 200:
                    status_data = response.json()
                    status = status_data.get("status", "").upper()

                    job["status_response"] = status_data
                    job["status"] = status

                    if status in ("COMPLETED", "FAILED"):
                        job["terminal_at"] = timestamp()
                        del pending[job_id]

                else:
                    job["last_status_http_code"] = (
                        response.status_code
                    )

            except requests.RequestException as exc:
                job["last_status_error"] = str(exc)

        if pending:
            time.sleep(STATUS_POLL_INTERVAL)

    for job in pending.values():
        job["status"] = "TIMED_OUT"

    return jobs


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--video",
        required=True,
        help="Path to the video used for all test uploads",
    )
    parser.add_argument(
        "--jobs",
        type=int,
        default=TOTAL_JOBS,
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=UPLOAD_INTERVAL,
    )
    args = parser.parse_args()

    video_path = Path(args.video)

    if not video_path.is_file():
        raise FileNotFoundError(video_path)

    if args.jobs <= JOBS_BEFORE_FAILURE:
        raise ValueError(
            f"--jobs must be greater than {JOBS_BEFORE_FAILURE}"
        )

    results_dir = Path(RESULTS_DIR) / (
        datetime.now().strftime(
            "%Y%m%d-%H%M%S"
        ) + "-kafka-broker-failure-under-load"
    )
    results_dir.mkdir(parents=True, exist_ok=True)

    result = {
        "experiment": "kafka-broker-failure-under-load",
        "started_at": timestamp(),
        "api_url": API_URL,
        "broker": BROKER,
        "video": str(video_path),
        "total_jobs": args.jobs,
        "upload_interval_seconds": args.interval,
        "jobs_before_failure": JOBS_BEFORE_FAILURE,
        "uploads": [],
        "broker_recovery": {},
        "result": "FAILED",
    }

    chaos_applied = False
    original_broker = None

    try:
        check_api()

        original_broker = get_broker()
        if not original_broker or not original_broker["ready"]:
            raise RuntimeError("Broker is not Ready before experiment")

        result["baseline_broker"] = original_broker

        existing = kubectl([
            "get", "podchaos", CHAOS_NAME,
            "-n", CHAOS_NAMESPACE,
        ])

        if existing.returncode == 0:
            raise RuntimeError(
                f"Chaos resource {CHAOS_NAME} already exists"
            )

        if not MANIFEST.is_file():
            raise FileNotFoundError(MANIFEST)

        print(f"Starting experiment: {args.jobs} uploads")

        for index in range(args.jobs):
            if index == JOBS_BEFORE_FAILURE:
                print("Injecting Kafka broker failure...")

                injection_started = time.monotonic()
                result["injection_started_at"] = timestamp()

                applied = kubectl([
                    "apply", "-f", str(MANIFEST)
                ])

                if applied.returncode != 0:
                    raise RuntimeError(applied.stderr)

                chaos_applied = True

                injected = wait_for_chaos_injection()
                result["chaos_mesh_all_injected"] = injected

                if not injected:
                    raise RuntimeError(
                        "Chaos Mesh did not confirm injection"
                    )

                result["injection_confirmation_seconds"] = round(
                    time.monotonic() - injection_started, 3
                )

                print("Broker failure injected. Continuing uploads.")

            phase = (
                "before_failure"
                if index < JOBS_BEFORE_FAILURE
                else "after_injection"
            )

            print(f"Uploading job {index + 1}/{args.jobs}")

            upload = upload_video(
                video_path,
                index + 1,
                phase,
            )
            result["uploads"].append(upload)

            if upload.get("accepted"):
                print(f"  Accepted: {upload.get('job_id')}")
            else:
                print(f"  Upload failed: {upload.get('error', upload.get('http_status'))}")

            if index < args.jobs - 1:
                time.sleep(args.interval)

        print("Waiting for Kafka broker replacement...")

        result["broker_recovery"] = wait_for_broker_replacement(
            original_broker["uid"]
        )

        print("Waiting for accepted jobs to finish...")

        accepted_jobs = [
            job for job in result["uploads"]
            if job.get("accepted") and job.get("job_id")
        ]

        poll_jobs(accepted_jobs)

        result["accepted_jobs"] = len(accepted_jobs)
        result["upload_failures"] = sum(
            not job.get("accepted", False)
            for job in result["uploads"]
        )
        result["completed_jobs"] = sum(
            job.get("status") == "COMPLETED"
            for job in accepted_jobs
        )
        result["failed_jobs"] = sum(
            job.get("status") == "FAILED"
            for job in accepted_jobs
        )
        result["timed_out_jobs"] = sum(
            job.get("status") == "TIMED_OUT"
            for job in accepted_jobs
        )

        all_accepted_completed = (
            bool(accepted_jobs)
            and result["completed_jobs"] == len(accepted_jobs)
        )

        result["result"] = (
            "PASSED" if all_accepted_completed else "FAILED"
        )

    except Exception as exc:
        result["error"] = str(exc)

    finally:
        if chaos_applied:
            cleanup = kubectl([
                "delete", "podchaos", CHAOS_NAME,
                "-n", CHAOS_NAMESPACE,
                "--ignore-not-found=true",
                "--wait=true",
                "--timeout=60s",
            ])

            result["chaos_cleanup"] = {
                "success": cleanup.returncode == 0,
                "output": cleanup.stdout,
                "error": cleanup.stderr,
            }

        result["finished_at"] = timestamp()

        output_file = results_dir / "result.json"
        output_file.write_text(
            json.dumps(result, indent=2)
        )

        print("\nExperiment result:")
        print(json.dumps(result, indent=2))
        print(f"\nSaved to: {output_file}")

    if result["result"] != "PASSED":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
