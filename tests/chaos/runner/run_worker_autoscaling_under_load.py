#!/usr/bin/env python3
"""Measure KEDA Kafka-lag autoscaling of ffmpeg-worker.

Run from the repository root:
  python tests/chaos/runner/run_worker_autoscaling_under_load.py
"""
from __future__ import annotations

import argparse
import json
import logging
import subprocess
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import requests
from tests.config import API_URL, K8S_NAMESPACE, VIDEO_DIR, RESULTS_DIR

LOG = logging.getLogger("worker-autoscaling")
DEPLOYMENT = "ffmpeg-worker"
HPA = "keda-hpa-ffmpeg-scaler"
WEBM_MAGIC = bytes.fromhex("1a45dfa3")


def now():
    return datetime.now(timezone.utc).isoformat()


def kubectl_json(*args):
    p = subprocess.run(["kubectl", *args, "-o", "json"], check=True,
                       capture_output=True, text=True, timeout=20)
    return json.loads(p.stdout)


def cluster_sample():
    dep = kubectl_json("get", "deployment", DEPLOYMENT, "-n", K8S_NAMESPACE)
    pods = kubectl_json("get", "pods", "-n", K8S_NAMESPACE,
                        "-l", "app=ffmpeg-worker")
    ready_names = []
    for pod in pods.get("items", []):
        if any(c.get("type") == "Ready" and c.get("status") == "True"
               for c in pod.get("status", {}).get("conditions", [])):
            ready_names.append(pod["metadata"]["name"])
    hpa = kubectl_json("get", "hpa", HPA, "-n", K8S_NAMESPACE)
    hs = hpa.get("status", {})
    return {
        "timestamp": now(),
        "workers": {
            "desired_replicas": dep.get("spec", {}).get("replicas", 0),
            "available_replicas": dep.get("status", {}).get("availableReplicas", 0),
            "ready_replicas": len(ready_names),
            "ready_pods": ready_names,
        },
        "hpa": {
            "current_replicas": hs.get("currentReplicas"),
            "desired_replicas": hs.get("desiredReplicas"),
            "current_metrics": hs.get("currentMetrics", []),
            "conditions": hs.get("conditions", []),
        },
    }


class Runner:
    def __init__(self, args):
        self.args = args
        self.api = API_URL.rstrip("/")
        self.t0 = time.monotonic()
        self.samples = []
        self.jobs = []
        self.errors = []
        self.scale_events = {}
        self.stop_event = threading.Event()
        self.lock = threading.Lock()

    def elapsed(self):
        return round(time.monotonic() - self.t0, 3)

    def sample(self):
        item = {"elapsed_seconds": self.elapsed()}
        try:
            item.update(cluster_sample())
            ready = item["workers"]["ready_replicas"]
            with self.lock:
                for n in (2, 3):
                    if ready >= n and str(n) not in self.scale_events:
                        self.scale_events[str(n)] = {
                            "elapsed_seconds": self.elapsed(), "timestamp": now()
                        }
        except Exception as exc:
            item["observation_error"] = str(exc)
        with self.lock:
            self.samples.append(item)
        return item

    def monitor(self):
        while not self.stop_event.is_set():
            self.sample()
            self.stop_event.wait(self.args.sample_interval)

    def inputs(self):
        root = Path(VIDEO_DIR)
        files = sorted(p for p in root.glob("*.mp4") if p.is_file())
        if not files:
            files = sorted(p for p in (root / "input").glob("*.mp4") if p.is_file())
        if not files:
            raise RuntimeError(f"No MP4 inputs found in {root} or {root / 'input'}")
        return files

    def submit(self):
        videos = self.inputs()
        LOG.info("Submitting %d jobs", self.args.jobs)
        for i in range(self.args.jobs):
            source = videos[i % len(videos)]
            record = {
                "sequence": i + 1, "source": str(source),
                "submitted_at": now(), "submitted_elapsed_seconds": self.elapsed(),
            }
            try:
                # The API's multipart upload field is assumed to be named "file".
                with source.open("rb") as f:
                    r = requests.post(
                        f"{self.api}/upload",
                        files={"file": (source.name, f, "video/mp4")},
                        timeout=self.args.upload_timeout,
                    )
                record["http_status"] = r.status_code
                if r.status_code not in (200, 201, 202):
                    raise RuntimeError(f"Upload HTTP {r.status_code}: {r.text[:400]}")
                body = r.json()
                job_id = body.get("job_id") or body.get("id")
                if not job_id:
                    raise RuntimeError(f"Upload response has no job_id: {body}")
                record.update(accepted=True, job_id=str(job_id))
                LOG.info("Accepted %d/%d: %s", i + 1, self.args.jobs, job_id)
            except Exception as exc:
                record.update(accepted=False, error=str(exc))
                self.errors.append(f"submission {i + 1}: {exc}")
                LOG.exception("Submission %d failed", i + 1)
            record["submission_finished_at"] = now()
            self.jobs.append(record)
            if self.args.submit_interval:
                time.sleep(self.args.submit_interval)

    def poll_statuses(self):
        pending = {j["job_id"]: j for j in self.jobs
                   if j.get("accepted") and j.get("job_id")}
        deadline = time.monotonic() + self.args.job_timeout
        while pending and time.monotonic() < deadline:
            for job_id, job in list(pending.items()):
                try:
                    r = requests.get(f"{self.api}/status/{job_id}", timeout=10)
                    job["last_status_http"] = r.status_code
                    if r.status_code == 200:
                        body = r.json()
                        status = str(body.get("status", "UNKNOWN")).upper()
                        job["status"] = status
                        job["status_payload"] = body
                        if status in {"COMPLETED", "FAILED", "ERROR"}:
                            job["terminal_at"] = now()
                            job["terminal_elapsed_seconds"] = self.elapsed()
                            pending.pop(job_id, None)
                    else:
                        job["status_error"] = f"HTTP {r.status_code}: {r.text[:200]}"
                except Exception as exc:
                    job["status_error"] = str(exc)
            time.sleep(self.args.status_interval)
        for job_id, job in pending.items():
            job["status"] = job.get("status", "TIMED_OUT")
            job["timed_out"] = True
            self.errors.append(f"{job_id} did not reach terminal state")

    def validate_outputs(self):
        for job in self.jobs:
            if not job.get("accepted"):
                continue
            if job.get("status") != "COMPLETED":
                job["output_valid"] = False
                continue
            try:
                r = requests.get(f"{self.api}/get/{job['job_id']}",
                                 timeout=self.args.download_timeout)
                job["output_http_status"] = r.status_code
                job["output_bytes"] = len(r.content)
                job["output_valid"] = (
                    r.status_code == 200 and bool(r.content)
                    and r.content.startswith(WEBM_MAGIC)
                )
                if not job["output_valid"]:
                    job["output_error"] = "Expected nonempty WebM/EBML output"
            except Exception as exc:
                job["output_valid"] = False
                job["output_error"] = str(exc)

    def wait_scale_down(self):
        deadline = time.monotonic() + self.args.scale_down_timeout
        while time.monotonic() < deadline:
            s = self.sample()
            if (s.get("workers", {}).get("ready_replicas") == 1
                    and s.get("hpa", {}).get("desired_replicas") == 1):
                return True
            time.sleep(self.args.sample_interval)
        return False

    def run(self):
        started_at = now()
        baseline = cluster_sample()
        LOG.info("Baseline: %s", json.dumps(baseline, default=str))
        thread = threading.Thread(target=self.monitor, daemon=True)
        thread.start()
        try:
            self.submit()
            self.poll_statuses()
            self.validate_outputs()
            scale_down = self.wait_scale_down()
        finally:
            self.stop_event.set()
            thread.join(timeout=5)
            self.sample()

        accepted = [j for j in self.jobs if j.get("accepted")]
        completed = [j for j in accepted if j.get("status") == "COMPLETED"]
        valid = [j for j in completed if j.get("output_valid")]
        max_ready = max((s.get("workers", {}).get("ready_replicas", 0)
                         for s in self.samples), default=0)
        all_outputs_ok = (len(accepted) == self.args.jobs
                          and len(completed) == len(accepted)
                          and len(valid) == len(accepted))
        reached_max = max_ready >= self.args.expected_max_workers
        result = {
            "experiment": "worker-autoscaling-under-load",
            "started_at": started_at, "finished_at": now(),
            "api_url": self.api, "namespace": K8S_NAMESPACE,
            "configuration": vars(self.args),
            "baseline": baseline,
            "submitted_jobs": len(self.jobs), "accepted_jobs": len(accepted),
            "completed_jobs": len(completed), "valid_outputs": len(valid),
            "max_ready_workers_observed": max_ready,
            "scale_events": self.scale_events,
            "scale_down_to_one_confirmed": scale_down,
            "all_jobs_completed_with_valid_outputs": all_outputs_ok,
            "scaling_to_expected_max_confirmed": reached_max,
            "samples": self.samples, "jobs": self.jobs, "errors": self.errors,
            "result": "PASSED" if reached_max and all_outputs_ok and scale_down else
                      "PARTIAL" if all_outputs_ok else "FAILED",
        }
        return result


def parse_args():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--jobs", type=int, default=30)
    p.add_argument("--submit-interval", type=float, default=0.1)
    p.add_argument("--sample-interval", type=float, default=2.0)
    p.add_argument("--status-interval", type=float, default=2.0)
    p.add_argument("--job-timeout", type=float, default=1800)
    p.add_argument("--scale-down-timeout", type=float, default=480)
    p.add_argument("--upload-timeout", type=float, default=120)
    p.add_argument("--download-timeout", type=float, default=120)
    p.add_argument("--expected-max-workers", type=int, choices=(1, 2, 3), default=3)
    p.add_argument("--output", type=Path)
    args = p.parse_args()
    if args.jobs < 1:
        p.error("--jobs must be positive")
    return args


def main():
    args = parse_args()
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s")
    output_dir = Path(RESULTS_DIR) / "worker-autoscaling"
    output_dir.mkdir(parents=True, exist_ok=True)
    output = args.output or output_dir / (
        f"worker-autoscaling-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}-"
        f"{uuid.uuid4().hex[:8]}.json"
    )
    runner = Runner(args)
    try:
        result = runner.run()
    except Exception as exc:
        LOG.exception("Experiment aborted")
        result = {
            "experiment": "worker-autoscaling-under-load",
            "finished_at": now(), "result": "ERROR", "error": str(exc),
            "samples": runner.samples, "jobs": runner.jobs,
            "errors": runner.errors,
        }
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(result, indent=2, default=str) + "\n")
    print(json.dumps(result, indent=2, default=str))
    print(f"\nResult written to: {output}")
    return 0 if result["result"] in {"PASSED", "PARTIAL"} else 1


if __name__ == "__main__":
    raise SystemExit(main())
