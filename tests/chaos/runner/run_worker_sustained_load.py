#!/usr/bin/env python3
"""Measure KEDA worker autoscaling under sustained video-job arrivals.

Run from the repository root:
  python tests/chaos/runner/run_worker_sustained_load.py

The runner submits jobs at a fixed interval for the configured duration while
sampling worker/HPA state and polling job statuses concurrently.
"""
from __future__ import annotations

import argparse
import json
import logging
import math
import statistics
import subprocess
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import requests
from tests.config import API_URL, K8S_NAMESPACE, VIDEO_DIR, RESULTS_DIR

LOG = logging.getLogger("worker-sustained-load")
DEPLOYMENT = "ffmpeg-worker"
HPA = "keda-hpa-ffmpeg-scaler"
WEBM_MAGIC = bytes.fromhex("1a45dfa3")
TERMINAL = {"COMPLETED", "FAILED", "ERROR"}


def now():
    return datetime.now(timezone.utc).isoformat()


def kubectl_json(*args):
    p = subprocess.run(
        ["kubectl", *args, "-o", "json"], check=True,
        capture_output=True, text=True, timeout=20,
    )
    return json.loads(p.stdout)


def cluster_sample():
    dep = kubectl_json("get", "deployment", DEPLOYMENT, "-n", K8S_NAMESPACE)
    pods = kubectl_json(
        "get", "pods", "-n", K8S_NAMESPACE, "-l", "app=ffmpeg-worker"
    )
    ready_names = []
    for pod in pods.get("items", []):
        if any(
            c.get("type") == "Ready" and c.get("status") == "True"
            for c in pod.get("status", {}).get("conditions", [])
        ):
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
        self.submission_finished = threading.Event()
        self.lock = threading.Lock()
        self.status_thread = None

    def elapsed(self):
        return round(time.monotonic() - self.t0, 3)

    def inputs(self):
        root = Path(VIDEO_DIR)
        files = sorted(p for p in root.glob("*.mp4") if p.is_file())
        if not files:
            files = sorted(
                p for p in (root / "input").glob("*.mp4") if p.is_file()
            )
        if not files:
            raise RuntimeError(
                f"No MP4 inputs found in {root} or {root / 'input'}"
            )
        return files

    def sample(self):
        item = {"elapsed_seconds": self.elapsed()}
        try:
            item.update(cluster_sample())
            ready = item["workers"]["ready_replicas"]
            with self.lock:
                for n in (2, 3):
                    if ready >= n and str(n) not in self.scale_events:
                        self.scale_events[str(n)] = {
                            "elapsed_seconds": item["elapsed_seconds"],
                            "timestamp": item["timestamp"],
                        }
        except Exception as exc:
            item["observation_error"] = str(exc)
        with self.lock:
            self.samples.append(item)
        return item

    def monitor_cluster(self):
        while not self.stop_event.is_set():
            self.sample()
            self.stop_event.wait(self.args.sample_interval)

    def submit(self):
        videos = self.inputs()
        total = max(1, math.ceil(self.args.duration / self.args.submit_interval))
        LOG.info(
            "Sustained phase: %d jobs over %.1f seconds, target interval %.2f s",
            total, self.args.duration, self.args.submit_interval,
        )
        start = time.monotonic()
        for i in range(total):
            # Pace against absolute deadlines to avoid accumulating request time.
            target = start + i * self.args.submit_interval
            delay = target - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            source = videos[i % len(videos)]
            record = {
                "sequence": i + 1,
                "source": str(source),
                "submitted_at": now(),
                "submitted_elapsed_seconds": self.elapsed(),
            }
            try:
                with source.open("rb") as f:
                    response = requests.post(
                        f"{self.api}/upload",
                        files={"file": (source.name, f, "video/mp4")},
                        timeout=self.args.upload_timeout,
                    )
                record["http_status"] = response.status_code
                if response.status_code not in (200, 201, 202):
                    raise RuntimeError(
                        f"Upload HTTP {response.status_code}: "
                        f"{response.text[:400]}"
                    )
                body = response.json()
                job_id = body.get("job_id") or body.get("id")
                if not job_id:
                    raise RuntimeError(f"Upload response has no job_id: {body}")
                record.update(accepted=True, job_id=str(job_id))
                LOG.info(
                    "Accepted %d/%d: %s", i + 1, total, job_id
                )
            except Exception as exc:
                record.update(accepted=False, error=str(exc))
                with self.lock:
                    self.errors.append(f"submission {i + 1}: {exc}")
                LOG.exception("Submission %d failed", i + 1)
            record["submission_finished_at"] = now()
            record["submission_finished_elapsed_seconds"] = self.elapsed()
            with self.lock:
                self.jobs.append(record)
        self.submission_finished.set()
        LOG.info("Submission phase finished after %.1f seconds", self.elapsed())

    def poll_statuses(self):
        """Poll all known nonterminal jobs while submissions are in progress."""
        while not self.stop_event.is_set():
            with self.lock:
                pending = [
                    j for j in self.jobs
                    if j.get("accepted") and j.get("job_id")
                    and j.get("status") not in TERMINAL
                    and not j.get("timed_out")
                ]
            for job in pending:
                try:
                    response = requests.get(
                        f"{self.api}/status/{job['job_id']}", timeout=10
                    )
                    job["last_status_http"] = response.status_code
                    if response.status_code == 200:
                        body = response.json()
                        status = str(body.get("status", "UNKNOWN")).upper()
                        job["status"] = status
                        job["status_payload"] = body
                        if status in TERMINAL:
                            job["terminal_at"] = now()
                            job["terminal_elapsed_seconds"] = self.elapsed()
                    else:
                        job["status_error"] = (
                            f"HTTP {response.status_code}: "
                            f"{response.text[:200]}"
                        )
                except Exception as exc:
                    job["status_error"] = str(exc)
            self.stop_event.wait(self.args.status_interval)

    def wait_for_completion(self):
        deadline = time.monotonic() + self.args.job_timeout
        while time.monotonic() < deadline:
            with self.lock:
                pending = [
                    j for j in self.jobs
                    if j.get("accepted")
                    and j.get("status") not in TERMINAL
                ]
            if self.submission_finished.is_set() and not pending:
                return
            time.sleep(min(1.0, self.args.status_interval))
        with self.lock:
            for job in self.jobs:
                if job.get("accepted") and job.get("status") not in TERMINAL:
                    job["status"] = job.get("status", "TIMED_OUT")
                    job["timed_out"] = True
                    self.errors.append(
                        f"{job.get('job_id')} did not reach terminal state"
                    )

    def validate_outputs(self):
        with self.lock:
            jobs = list(self.jobs)
        for job in jobs:
            if not job.get("accepted"):
                continue
            if job.get("status") != "COMPLETED":
                job["output_valid"] = False
                continue
            try:
                response = requests.get(
                    f"{self.api}/get/{job['job_id']}",
                    timeout=self.args.download_timeout,
                )
                job["output_http_status"] = response.status_code
                job["output_bytes"] = len(response.content)
                job["output_valid"] = (
                    response.status_code == 200
                    and bool(response.content)
                    and response.content.startswith(WEBM_MAGIC)
                )
                if not job["output_valid"]:
                    job["output_error"] = (
                        "Expected nonempty WebM/EBML output"
                    )
            except Exception as exc:
                job["output_valid"] = False
                job["output_error"] = str(exc)

    def wait_scale_down(self):
        deadline = time.monotonic() + self.args.scale_down_timeout
        while time.monotonic() < deadline:
            sample = self.sample()
            if (
                sample.get("workers", {}).get("ready_replicas") == 1
                and sample.get("hpa", {}).get("desired_replicas") == 1
            ):
                return True
            time.sleep(self.args.sample_interval)
        return False

    @staticmethod
    def metric_values(samples):
        values = []
        for sample in samples:
            for metric in sample.get("hpa", {}).get("current_metrics", []):
                external = metric.get("external", {})
                value = external.get("current", {}).get("averageValue")
                if value is not None:
                    try:
                        values.append({
                            "elapsed_seconds": sample.get("elapsed_seconds"),
                            "value": float(str(value).rstrip("m")),
                            "raw_value": value,
                        })
                    except (TypeError, ValueError):
                        pass
        return values

    def run(self):
        started_at = now()
        baseline = cluster_sample()
        LOG.info("Baseline: %s", json.dumps(baseline, default=str))

        cluster_thread = threading.Thread(
            target=self.monitor_cluster, daemon=True
        )
        status_thread = threading.Thread(
            target=self.poll_statuses, daemon=True
        )
        cluster_thread.start()
        status_thread.start()
        try:
            self.submit()
            self.wait_for_completion()
            # Stop the status poller only after every job is terminal or timed out.
            self.validate_outputs()
            scale_down = self.wait_scale_down()
        finally:
            self.stop_event.set()
            cluster_thread.join(timeout=5)
            status_thread.join(timeout=5)
            self.sample()

        with self.lock:
            jobs = list(self.jobs)
            samples = list(self.samples)
            errors = list(self.errors)
            scale_events = dict(self.scale_events)

        accepted = [j for j in jobs if j.get("accepted")]
        completed = [j for j in accepted if j.get("status") == "COMPLETED"]
        valid = [j for j in completed if j.get("output_valid")]
        max_ready = max(
            (s.get("workers", {}).get("ready_replicas", 0) for s in samples),
            default=0,
        )
        all_outputs_ok = (
            len(accepted) == max(1, math.ceil(
                self.args.duration / self.args.submit_interval
            ))
            and len(completed) == len(accepted)
            and len(valid) == len(accepted)
        )

        active_end = self.elapsed()
        terminal_times = [
            j.get("terminal_elapsed_seconds") for j in completed
            if j.get("terminal_elapsed_seconds") is not None
        ]
        completion_times = [
            j["terminal_elapsed_seconds"] - j["submitted_elapsed_seconds"]
            for j in completed
            if j.get("terminal_elapsed_seconds") is not None
        ]
        ready_during_load = [
            s.get("workers", {}).get("ready_replicas", 0)
            for s in samples
            if s.get("elapsed_seconds", 0) <= self.args.duration
        ]
        metric_values = self.metric_values(samples)
        lag_summary = None
        if metric_values:
            values = [m["value"] for m in metric_values]
            lag_summary = {
                "sample_count": len(values),
                "min": min(values),
                "max": max(values),
                "mean": round(statistics.mean(values), 3),
                "first_sample": metric_values[0],
                "last_sample": metric_values[-1],
            }

        result = {
            "experiment": "worker-sustained-load",
            "started_at": started_at,
            "finished_at": now(),
            "api_url": self.api,
            "namespace": K8S_NAMESPACE,
            "configuration": vars(self.args),
            "baseline": baseline,
            "submission_phase": {
                "target_duration_seconds": self.args.duration,
                "target_interval_seconds": self.args.submit_interval,
                "actual_elapsed_seconds": active_end,
                "target_jobs": max(1, math.ceil(
                    self.args.duration / self.args.submit_interval
                )),
                "actual_submission_rate_jobs_per_second": (
                    len(jobs) / max(self.args.duration, 0.001)
                ),
            },
            "submitted_jobs": len(jobs),
            "accepted_jobs": len(accepted),
            "completed_jobs": len(completed),
            "valid_outputs": len(valid),
            "max_ready_workers_observed": max_ready,
            "min_ready_workers_during_submission": (
                min(ready_during_load) if ready_during_load else None
            ),
            "scale_events": scale_events,
            "kafka_lag_metric_summary": lag_summary,
            "average_job_completion_seconds": (
                round(statistics.mean(completion_times), 3)
                if completion_times else None
            ),
            "scale_down_to_one_confirmed": scale_down,
            "all_jobs_completed_with_valid_outputs": all_outputs_ok,
            "scaling_to_expected_max_confirmed": (
                max_ready >= self.args.expected_max_workers
            ),
            "samples": samples,
            "jobs": jobs,
            "errors": errors,
            "result": (
                "PASSED"
                if max_ready >= self.args.expected_max_workers
                and all_outputs_ok and scale_down
                else "PARTIAL" if all_outputs_ok else "FAILED"
            ),
        }
        return result


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--duration", type=float, default=180.0)
    parser.add_argument("--submit-interval", type=float, default=1.0)
    parser.add_argument("--sample-interval", type=float, default=2.0)
    parser.add_argument("--status-interval", type=float, default=2.0)
    parser.add_argument("--job-timeout", type=float, default=1800.0)
    parser.add_argument("--scale-down-timeout", type=float, default=480.0)
    parser.add_argument("--upload-timeout", type=float, default=120.0)
    parser.add_argument("--download-timeout", type=float, default=120.0)
    parser.add_argument(
        "--expected-max-workers", type=int, choices=(1, 2, 3), default=3
    )
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.duration <= 0:
        parser.error("--duration must be positive")
    if args.submit_interval <= 0:
        parser.error("--submit-interval must be positive")
    return args


def main():
    args = parse_args()
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    output_dir = Path(RESULTS_DIR) / "worker-autoscaling"
    output_dir.mkdir(parents=True, exist_ok=True)
    output = args.output or output_dir / (
        f"worker-sustained-load-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}-"
        f"{uuid.uuid4().hex[:8]}.json"
    )
    runner = Runner(args)
    try:
        result = runner.run()
    except Exception as exc:
        LOG.exception("Experiment aborted")
        result = {
            "experiment": "worker-sustained-load",
            "finished_at": now(),
            "result": "ERROR",
            "error": str(exc),
            "samples": runner.samples,
            "jobs": runner.jobs,
            "errors": runner.errors,
        }
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(result, indent=2, default=str) + "\n")
    print(json.dumps(result, indent=2, default=str))
    print(f"\nResult written to: {output}")
    return 0 if result["result"] in {"PASSED", "PARTIAL"} else 1


if __name__ == "__main__":
    raise SystemExit(main())
