#!/usr/bin/env python3
"""Check that KEDA scales workers down safely after a burst of video jobs.

Run from the repository root:
  python -m tests.chaos.runner.run_worker_scale_down

Timeline:
  burst of jobs -> backlog -> KEDA scales workers up (1 -> N) -> backlog drains ->
  a slow trickle of jobs keeps workers busy -> KEDA/HPA scales down on its own ->
  wait for every accepted job -> verify status and output of every job.

Workers are never deleted by this runner. The point is KEDA/HPA's natural
scale-down and whether conversions that are in flight when a pod is removed
survive it. Each worker pod's log is streamed live (a removed pod's logs are
gone afterwards), so the job a pod was converting when it was told to stop can
be identified and followed to completion.

--trickle-interval 0 disables the trickle ("burst, then nothing"). Workers are
then idle by the time KEDA scales down, which only verifies idle scale-down.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import json
import logging
import math
import re
import statistics
import subprocess
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import requests
from tests.config import API_URL, K8S_NAMESPACE, VIDEO_DIR, RESULTS_DIR

LOG = logging.getLogger("worker-scale-down")
DEPLOYMENT = "ffmpeg-worker"
HPA = "keda-hpa-ffmpeg-scaler"
WORKER_LABEL = "app=ffmpeg-worker"
BROKER_CLI_POD = "kafka-broker-0"
KAFKA_GROUP = "ffmpeg-workers"
KAFKA_BOOTSTRAP = "kafka:9092"
WEBM_MAGIC = bytes.fromhex("1a45dfa3")
TERMINAL = {"COMPLETED", "FAILED", "ERROR"}
JOB_LINE = re.compile(r"(Processing job|COMPLETED and committed job):?\s+([0-9a-fA-F-]{8,})")
SHUTDOWN_LINE = re.compile(r"sigterm|shutdown|shutting down|graceful|terminat", re.I)


# ---------------------------------------------------------------- helpers
def now() -> str:
    return datetime.now(timezone.utc).isoformat()


_TS = re.compile(r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(\.\d+)?(Z|[+-]\d{2}:\d{2})?")


def parse_ts(value: str | None) -> datetime | None:
    """Parse an RFC3339 timestamp (nanosecond precision is truncated)."""
    if not value:
        return None
    m = _TS.search(value)
    if not m:
        return None
    base, frac, tz = m.groups()
    tz = "+00:00" if tz in (None, "Z") else tz
    try:
        return datetime.fromisoformat(f"{base}{(frac or '')[:7]}{tz}")
    except ValueError:
        return None


def kubectl_json(*args: str) -> dict[str, Any]:
    p = subprocess.run(["kubectl", *args, "-o", "json"], check=True,
                       capture_output=True, text=True, timeout=20)
    return json.loads(p.stdout)


def worker_pods() -> list[dict[str, Any]]:
    items = kubectl_json("get", "pods", "-n", K8S_NAMESPACE, "-l", WORKER_LABEL).get("items", [])
    pods = []
    for pod in items:
        md, st = pod.get("metadata", {}), pod.get("status", {})
        pods.append({
            "name": md.get("name"), "uid": md.get("uid"), "phase": st.get("phase"),
            "ready": any(c.get("type") == "Ready" and c.get("status") == "True"
                         for c in st.get("conditions", [])),
            "created_at": md.get("creationTimestamp"),
            "deletion_timestamp": md.get("deletionTimestamp"),
            "grace_seconds": md.get("deletionGracePeriodSeconds"),
        })
    return pods


def cluster_sample() -> dict[str, Any]:
    dep = kubectl_json("get", "deployment", DEPLOYMENT, "-n", K8S_NAMESPACE)
    pods = worker_pods()
    ready_names = [p["name"] for p in pods if p["ready"]]
    hs = kubectl_json("get", "hpa", HPA, "-n", K8S_NAMESPACE).get("status", {})
    return {
        "timestamp": now(),
        "workers": {
            "desired_replicas": dep.get("spec", {}).get("replicas", 0),
            "available_replicas": dep.get("status", {}).get("availableReplicas", 0),
            "ready_replicas": len(ready_names),
            "ready_pods": ready_names,
        },
        "pods": pods,
        "hpa": {
            "current_replicas": hs.get("currentReplicas"),
            "desired_replicas": hs.get("desiredReplicas"),
            "current_metrics": hs.get("currentMetrics", []),
            "conditions": hs.get("conditions", []),
        },
    }


def parse_group_output(text: str) -> list[dict[str, Any]]:
    """Parse `kafka-consumer-groups.sh --describe` into per-partition rows."""
    rows: list[dict[str, Any]] = []
    cols: list[str] | None = None
    for line in text.splitlines():
        parts = line.split()
        if not parts:
            continue
        if "TOPIC" in parts and "LOG-END-OFFSET" in parts:
            cols = parts
            continue
        if cols is None:
            continue
        idx = {c: cols.index(c) for c in ("TOPIC", "PARTITION", "CURRENT-OFFSET",
                                          "LOG-END-OFFSET", "LAG") if c in cols}
        if len(parts) <= max(idx.values()):
            continue

        def num(col: str) -> int | None:
            v = parts[idx[col]] if col in idx else "-"
            return int(v) if v.lstrip("-").isdigit() and v != "-" else None

        rows.append({"topic": parts[idx["TOPIC"]], "partition": num("PARTITION"),
                     "current": num("CURRENT-OFFSET"), "log_end": num("LOG-END-OFFSET"),
                     "lag": num("LAG")})
    return rows


def sum_field(rows: list[dict[str, Any]], topic: str, field: str) -> int | None:
    values = [r[field] for r in rows if r["topic"] == topic and r[field] is not None]
    return sum(values) if values else None


def kafka_lag_sample(topic: str) -> dict[str, Any]:
    p = subprocess.run(
        ["kubectl", "exec", "-n", K8S_NAMESPACE, BROKER_CLI_POD, "-c", "kafka", "--",
         "/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", KAFKA_BOOTSTRAP,
         "--describe", "--group", KAFKA_GROUP],
        capture_output=True, text=True, timeout=30)
    rows = parse_group_output(p.stdout)
    return {"timestamp": now(), "returncode": p.returncode,
            "lag": sum_field(rows, topic, "lag"), "log_end": sum_field(rows, topic, "log_end"),
            "current": sum_field(rows, topic, "current"), "error": p.stderr.strip()[:200]}


# ---------------------------------------------------------------- analysis
def removed_pod_report(pod_life: dict[str, dict[str, Any]], events: list[dict[str, Any]],
                       jobs_by_id: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    """For every pod that was removed: which job (if any) was in flight, and what became of it."""
    reports = []
    for name, life in sorted(pod_life.items()):
        if not life.get("deletion_timestamp") and not life.get("gone_at"):
            continue
        dts = parse_ts(life.get("deletion_timestamp"))
        term_req = (dts - timedelta(seconds=life.get("grace_seconds") or 0)
                    if dts else parse_ts(life.get("gone_at")))
        pod_events = sorted((e for e in events if e["pod"] == name
                             and e["kind"] in ("processing", "commit") and e.get("_ts")
                             and e["job_id"] in jobs_by_id), key=lambda e: e["_ts"])
        started: dict[str, datetime] = {}
        committed: dict[str, datetime] = {}
        for e in pod_events:
            if e["kind"] == "processing":
                started[e["job_id"]] = e["_ts"]
            else:
                committed.setdefault(e["job_id"], e["_ts"])
        in_flight = []
        for job_id, ts in started.items():
            if term_req is None or ts >= term_req:
                continue
            if job_id in committed and committed[job_id] < term_req:
                continue
            same = committed.get(job_id)
            elsewhere = [e for e in events if e["job_id"] == job_id and e["kind"] == "commit"
                         and e["pod"] != name and e.get("_ts") and e["_ts"] >= term_req]
            how = ("finished_on_same_pod_after_sigterm" if same and same >= term_req
                   else "redelivered_and_committed_elsewhere" if elsewhere
                   else "no_commit_observed")
            job = jobs_by_id[job_id]
            in_flight.append({
                "job_id": job_id, "outcome": how,
                "final_status": job.get("status"), "output_valid": bool(job.get("output_valid")),
                "survived": job.get("status") == "COMPLETED" and bool(job.get("output_valid"))})
        reports.append({
            "pod": name, "termination_requested_at": term_req.isoformat() if term_req else None,
            "gone_at": life.get("gone_at"), "grace_seconds": life.get("grace_seconds"),
            "in_flight_jobs": in_flight, "idle_when_terminated": not in_flight,
            "shutdown_log_lines": [e["line"] for e in events
                                   if e["pod"] == name and e["kind"] == "shutdown"][:5]})
    return reports


def analyse(*, jobs: list[dict[str, Any]], samples: list[dict[str, Any]],
            pod_life: dict[str, dict[str, Any]], events: list[dict[str, Any]],
            kafka: list[dict[str, Any]], scale_down_confirmed: bool,
            expected_max_workers: int, trickle_interval: float,
            lag_threshold: int) -> dict[str, Any]:
    ok_samples = [s for s in samples if "workers" in s]
    max_ready = max((s["workers"]["ready_replicas"] for s in ok_samples), default=0)
    events = [dict(e, _ts=parse_ts(e.get("ts"))) for e in events]
    jobs_by_id = {j["job_id"]: j for j in jobs if j.get("job_id")}

    accepted = [j for j in jobs if j.get("accepted")]
    completed = [j for j in accepted if j.get("status") == "COMPLETED"]
    valid = [j for j in completed if j.get("output_valid")]
    failed = [j["job_id"] for j in accepted if j.get("status") in ("FAILED", "ERROR")]
    nonterminal = [j["job_id"] for j in accepted if j.get("status") not in TERMINAL]
    not_found = [j["job_id"] for j in accepted if j.get("not_found")]
    upload_failures = len(jobs) - len(accepted)
    workload_ok = (bool(jobs) and upload_failures == 0 and len(completed) == len(accepted)
                   and len(valid) == len(accepted))

    # timeline: when did the lag fall back, and when did scale-down start
    peak_idx = next((i for i, s in enumerate(ok_samples)
                     if s["workers"]["ready_replicas"] == max_ready), None)
    first_scale_down = None
    if peak_idx is not None and max_ready > 1:
        for s in ok_samples[peak_idx:]:
            if (s["workers"]["ready_replicas"] < max_ready
                    or any(p.get("deletion_timestamp") for p in s["pods"])):
                first_scale_down = s["elapsed_seconds"]
                break
    lag_points = [(k["elapsed_seconds"], k["lag"]) for k in kafka if k.get("lag") is not None]
    lag_max = max((v for _, v in lag_points), default=None)
    lag_max_at = next((t for t, v in lag_points if v == lag_max), None)
    lag_back = next((t for t, v in lag_points
                     if lag_max_at is not None and t > lag_max_at and v <= lag_threshold), None)

    removed = removed_pod_report(pod_life, events, jobs_by_id)
    in_flight = [f for r in removed for f in r["in_flight_jobs"]]
    q4 = None if not in_flight else all(f["survived"] for f in in_flight)

    processed_on: dict[str, set[str]] = {}
    commits: dict[str, int] = {}
    for e in events:
        if e["job_id"] in jobs_by_id and e["kind"] == "processing":
            processed_on.setdefault(e["job_id"], set()).add(e["pod"])
        if e["job_id"] in jobs_by_id and e["kind"] == "commit":
            commits[e["job_id"]] = commits.get(e["job_id"], 0) + 1

    questions = {
        "Q1_scales_up_under_burst": max_ready >= expected_max_workers,
        "Q2_scales_down_to_one_naturally": scale_down_confirmed,
        "Q3_every_job_completed_with_valid_output": workload_ok,
        "Q4_in_flight_conversions_survive_scale_down": q4,
    }
    if any(v is False for v in questions.values()):
        result = "FAILED"
    elif q4 is None and trickle_interval > 0:
        result = "INCONCLUSIVE"   # nothing was in flight when a pod was removed
    else:
        result = "PASSED"
    times = [j["terminal_elapsed_seconds"] - j["submitted_elapsed_seconds"] for j in completed
             if j.get("terminal_elapsed_seconds") is not None]
    return {
        "application_result": result, "questions": questions,
        "summary": {
            "submitted": len(jobs), "accepted": len(accepted), "upload_failures": upload_failures,
            "completed": len(completed), "valid_outputs": len(valid), "failed": failed,
            "nonterminal": nonterminal, "not_found": not_found,
            "max_ready_workers": max_ready, "pods_removed": len(removed),
            "pods_removed_with_job_in_flight": sum(1 for r in removed if r["in_flight_jobs"]),
            "in_flight_jobs_at_scale_down": len(in_flight),
            "average_job_completion_seconds": round(statistics.mean(times), 3) if times else None,
        },
        "timeline": {
            "kafka_lag_max": lag_max, "kafka_lag_max_at_seconds": lag_max_at,
            "kafka_lag_back_to_threshold_at_seconds": lag_back,
            "first_scale_down_at_seconds": first_scale_down,
            "scale_down_delay_after_lag_drop_seconds": (
                round(first_scale_down - lag_back, 1)
                if first_scale_down is not None and lag_back is not None else None),
        },
        "removed_pods": removed,
        "redelivered_jobs": sorted(j for j, pods in processed_on.items() if len(pods) > 1),
        "jobs_committed_more_than_once": sorted(j for j, n in commits.items() if n > 1),
    }


# ---------------------------------------------------------------- runner
class Runner:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.api = API_URL.rstrip("/")
        self.t0 = time.monotonic()
        self.start_iso = now()
        self.samples: list[dict[str, Any]] = []
        self.kafka: list[dict[str, Any]] = []
        self.jobs: list[dict[str, Any]] = []
        self.errors: list[str] = []
        self.events: list[dict[str, Any]] = []
        self.pod_life: dict[str, dict[str, Any]] = {}
        self.scale_events: dict[str, Any] = {}
        self.peak_ready = 0
        self.stop_event = threading.Event()
        self.trickle_stop = threading.Event()
        self.submission_finished = threading.Event()
        self.lock = threading.Lock()
        self._seq = 0
        self._seen: set[tuple[str, str]] = set()
        self._streams: dict[str, dict[str, Any]] = {}
        self._procs: list[subprocess.Popen] = []
        self.burst_finished_elapsed: float | None = None

    def elapsed(self) -> float:
        return round(time.monotonic() - self.t0, 3)

    def inputs(self) -> list[Path]:
        root = Path(VIDEO_DIR)
        files = sorted(p for p in root.glob("*.mp4") if p.is_file())
        if not files:
            files = sorted(p for p in (root / "input").glob("*.mp4") if p.is_file())
        if not files:
            raise RuntimeError(f"No MP4 inputs found in {root} or {root / 'input'}")
        return files

    # ---- observers
    def _track_pods(self, pods: list[dict[str, Any]], ts: str) -> None:
        present = set()
        for p in pods:
            present.add(p["name"])
            life = self.pod_life.setdefault(p["name"], {
                "uid": p["uid"], "created_at": p["created_at"], "first_seen": ts})
            life["last_seen"] = ts
            if p.get("deletion_timestamp") and "deletion_timestamp" not in life:
                life.update(deletion_timestamp=p["deletion_timestamp"],
                            grace_seconds=p.get("grace_seconds"), terminating_first_seen=ts)
        for name, life in self.pod_life.items():
            if name not in present and "gone_at" not in life:
                life["gone_at"] = ts

    def sample(self) -> dict[str, Any]:
        item: dict[str, Any] = {"elapsed_seconds": self.elapsed()}
        try:
            item.update(cluster_sample())
            ready = item["workers"]["ready_replicas"]
            with self.lock:
                self.peak_ready = max(self.peak_ready, ready)
                for n in (2, 3):
                    if ready >= n and str(n) not in self.scale_events:
                        self.scale_events[str(n)] = {"elapsed_seconds": item["elapsed_seconds"],
                                                     "timestamp": item["timestamp"]}
                self._track_pods(item["pods"], item["timestamp"])
        except Exception as exc:  # noqa: BLE001
            item["observation_error"] = str(exc)
        with self.lock:
            self.samples.append(item)
        return item

    def monitor_cluster(self) -> None:
        while not self.stop_event.is_set():
            self.sample()
            self.stop_event.wait(self.args.sample_interval)

    def monitor_kafka(self) -> None:
        while not self.stop_event.is_set():
            try:
                item = kafka_lag_sample(self.args.topic)
                item["elapsed_seconds"] = self.elapsed()
                with self.lock:
                    self.kafka.append(item)
            except Exception as exc:  # noqa: BLE001
                with self.lock:
                    self.errors.append(f"kafka monitor: {exc}")
            self.stop_event.wait(self.args.kafka_interval)

    def _ingest(self, pod: str, line: str) -> None:
        ts_token, _, msg = line.partition(" ")
        m = JOB_LINE.search(msg)
        if m:
            kind, job_id = ("processing" if m.group(1).startswith("Processing") else "commit"), m.group(2)
        elif SHUTDOWN_LINE.search(msg):
            kind, job_id = "shutdown", None
        else:
            return
        with self.lock:
            if (pod, line) in self._seen:
                return
            self._seen.add((pod, line))
            self.events.append({"pod": pod, "ts": ts_token, "kind": kind, "job_id": job_id,
                                "line": msg.strip()[:300]})

    def _stream(self, name: str) -> None:
        proc = subprocess.Popen(
            ["kubectl", "logs", "-f", "--timestamps", "-n", K8S_NAMESPACE, name,
             f"--since-time={self.start_iso}"],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1)
        with self.lock:
            self._procs.append(proc)
        for line in proc.stdout:  # type: ignore[union-attr]
            self._ingest(name, line.rstrip("\n"))
        proc.wait()
        with self.lock:
            self._streams[name]["ended_at"] = now()

    def stream_logs(self) -> None:
        """Keep a live log stream open for every worker pod (removed pods lose their logs)."""
        while not self.stop_event.is_set():
            try:
                for p in worker_pods():
                    info = self._streams.get(p["name"])
                    dead = info is not None and not info["thread"].is_alive()
                    if p["phase"] != "Running" or p.get("deletion_timestamp") and info:
                        continue
                    if info is None or (dead and time.monotonic() - info["started"] > 3):
                        t = threading.Thread(target=self._stream, args=(p["name"],), daemon=True)
                        with self.lock:
                            self._streams[p["name"]] = {"thread": t, "started": time.monotonic()}
                        t.start()
            except Exception as exc:  # noqa: BLE001
                with self.lock:
                    self.errors.append(f"log streamer: {exc}")
            self.stop_event.wait(2.0)

    # ---- submissions
    def submit_one(self, phase: str) -> dict[str, Any]:
        videos = self.inputs()
        with self.lock:
            self._seq += 1
            seq = self._seq
        source = videos[(seq - 1) % len(videos)]
        record: dict[str, Any] = {"sequence": seq, "phase": phase, "source": str(source),
                                  "submitted_at": now(),
                                  "submitted_elapsed_seconds": self.elapsed()}
        try:
            with source.open("rb") as f:
                response = requests.post(f"{self.api}/upload",
                                         files={"file": (source.name, f, "video/mp4")},
                                         timeout=self.args.upload_timeout)
            record["http_status"] = response.status_code
            if response.status_code not in (200, 201, 202):
                raise RuntimeError(f"Upload HTTP {response.status_code}: {response.text[:400]}")
            body = response.json()
            job_id = body.get("job_id") or body.get("id")
            if not job_id:
                raise RuntimeError(f"Upload response has no job_id: {body}")
            record.update(accepted=True, job_id=str(job_id))
        except Exception as exc:  # noqa: BLE001
            record.update(accepted=False, error=str(exc))
            with self.lock:
                self.errors.append(f"submission {seq} ({phase}): {exc}")
        record["submission_finished_elapsed_seconds"] = self.elapsed()
        with self.lock:
            self.jobs.append(record)
        return record

    def submit_burst(self) -> None:
        LOG.info("Burst: %d jobs, concurrency %d", self.args.burst_jobs, self.args.burst_concurrency)
        with concurrent.futures.ThreadPoolExecutor(max_workers=self.args.burst_concurrency) as pool:
            list(pool.map(lambda _: self.submit_one("burst"), range(self.args.burst_jobs)))
        self.burst_finished_elapsed = self.elapsed()
        LOG.info("Burst submitted at %.1f s", self.burst_finished_elapsed)

    def trickle(self) -> None:
        start, i = time.monotonic(), 0
        while not self.trickle_stop.is_set():
            wait = start + i * self.args.trickle_interval - time.monotonic()
            if self.trickle_stop.wait(max(0.0, wait)):
                break
            self.submit_one("trickle")
            i += 1

    def poll_statuses(self) -> None:
        while not self.stop_event.is_set():
            with self.lock:
                pending = [j for j in self.jobs if j.get("accepted")
                           and j.get("status") not in TERMINAL and not j.get("timed_out")]
            for job in pending:
                try:
                    r = requests.get(f"{self.api}/status/{job['job_id']}", timeout=10)
                    job["last_status_http"] = r.status_code
                    job["not_found"] = r.status_code == 404
                    if r.status_code == 200:
                        body = r.json()
                        job["status"] = str(body.get("status", "UNKNOWN")).upper()
                        job["status_payload"] = body
                        if job["status"] in TERMINAL:
                            job["terminal_elapsed_seconds"] = self.elapsed()
                    else:
                        job["status_error"] = f"HTTP {r.status_code}: {r.text[:200]}"
                except Exception as exc:  # noqa: BLE001
                    job["status_error"] = str(exc)
            self.stop_event.wait(self.args.status_interval)

    # ---- waiting
    def wait_scale_up(self) -> bool:
        deadline = time.monotonic() + self.args.scale_up_timeout
        while time.monotonic() < deadline:
            with self.lock:
                if self.peak_ready >= self.args.expected_max_workers:
                    return True
            time.sleep(1.0)
        return False

    def wait_scale_down(self, deadline: float) -> bool:
        """Natural scale-down: back to one ready worker, HPA desired 1, nothing terminating."""
        while time.monotonic() < deadline:
            with self.lock:
                s = next((x for x in reversed(self.samples) if "workers" in x), None)
                peak = self.peak_ready
            if (s and peak >= 2 and s["workers"]["ready_replicas"] == 1
                    and s["hpa"]["desired_replicas"] == 1
                    and not any(p.get("deletion_timestamp") for p in s["pods"])):
                return True
            time.sleep(1.0)
        return False

    def wait_for_completion(self) -> None:
        deadline = time.monotonic() + self.args.job_timeout
        while time.monotonic() < deadline:
            with self.lock:
                pending = [j for j in self.jobs if j.get("accepted") and j.get("status") not in TERMINAL]
            if not pending:
                return
            time.sleep(1.0)
        with self.lock:
            for job in self.jobs:
                if job.get("accepted") and job.get("status") not in TERMINAL:
                    job["timed_out"] = True
                    self.errors.append(f"{job.get('job_id')} did not reach a terminal state")

    def validate_outputs(self) -> None:
        with self.lock:
            jobs = list(self.jobs)
        for job in jobs:
            if not job.get("accepted"):
                continue
            if job.get("status") != "COMPLETED":
                job["output_valid"] = False
                continue
            try:
                r = requests.get(f"{self.api}/get/{job['job_id']}", timeout=self.args.download_timeout)
                job["output_http_status"] = r.status_code
                job["output_bytes"] = len(r.content)
                job["output_valid"] = (r.status_code == 200 and bool(r.content)
                                       and r.content.startswith(WEBM_MAGIC))
                if not job["output_valid"]:
                    job["output_error"] = "Expected nonempty WebM/EBML output"
            except Exception as exc:  # noqa: BLE001
                job["output_valid"] = False
                job["output_error"] = str(exc)

    # ---- run
    def run(self) -> dict[str, Any]:
        started_at = now()
        baseline = cluster_sample()
        if baseline["workers"]["ready_replicas"] != 1:
            raise RuntimeError("Expected exactly 1 ready worker at start, found "
                               f"{baseline['workers']['ready_replicas']}; let KEDA settle first.")
        LOG.info("Baseline: %s", json.dumps(baseline["workers"], default=str))
        threads = [threading.Thread(target=t, daemon=True) for t in
                   (self.monitor_cluster, self.monitor_kafka, self.stream_logs, self.poll_statuses)]
        for t in threads:
            t.start()
        trickle_thread = None
        scale_up = scale_down = False
        try:
            self.submit_burst()
            if self.args.trickle_interval > 0:
                trickle_thread = threading.Thread(target=self.trickle, daemon=True)
                trickle_thread.start()
            scale_up = self.wait_scale_up()
            LOG.info("Scale-up to %d workers: %s", self.args.expected_max_workers, scale_up)
            if scale_up:
                scale_down = self.wait_scale_down(
                    time.monotonic() + self.args.scale_down_timeout)
                LOG.info("Natural scale-down to one worker: %s", scale_down)
            self.trickle_stop.set()
            if trickle_thread:
                trickle_thread.join(timeout=self.args.upload_timeout + 10)
            self.submission_finished.set()
            self.wait_for_completion()
            self.validate_outputs()
        finally:
            self.trickle_stop.set()
            self.stop_event.set()
            for t in threads:
                t.join(timeout=10)
            for proc in self._procs:
                proc.terminate()
            self.sample()

        with self.lock:
            jobs, samples, kafka = list(self.jobs), list(self.samples), list(self.kafka)
            events, pod_life = list(self.events), {k: dict(v) for k, v in self.pod_life.items()}
        analysis = analyse(jobs=jobs, samples=samples, pod_life=pod_life, events=events,
                           kafka=kafka, scale_down_confirmed=scale_down,
                           expected_max_workers=self.args.expected_max_workers,
                           trickle_interval=self.args.trickle_interval,
                           lag_threshold=self.args.lag_threshold)
        return {
            "experiment": "worker-scale-down", "started_at": started_at, "finished_at": now(),
            "api_url": self.api, "namespace": K8S_NAMESPACE, "configuration": vars(self.args),
            "baseline": baseline, "burst_finished_at_seconds": self.burst_finished_elapsed,
            "scale_events": dict(self.scale_events), **analysis,
            "result": analysis["application_result"],
            "pod_lifecycle": pod_life, "worker_log_events": events, "kafka_samples": kafka,
            "samples": samples, "jobs": jobs, "errors": list(self.errors),
        }


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--burst-jobs", type=int, default=40)
    p.add_argument("--burst-concurrency", type=int, default=4)
    p.add_argument("--trickle-interval", type=float, default=20.0,
                   help="seconds between jobs after the burst; 0 = none")
    p.add_argument("--sample-interval", type=float, default=2.0)
    p.add_argument("--status-interval", type=float, default=2.0)
    p.add_argument("--kafka-interval", type=float, default=8.0)
    p.add_argument("--scale-up-timeout", type=float, default=300.0)
    p.add_argument("--scale-down-timeout", type=float, default=1200.0)
    p.add_argument("--job-timeout", type=float, default=1800.0)
    p.add_argument("--upload-timeout", type=float, default=120.0)
    p.add_argument("--download-timeout", type=float, default=120.0)
    p.add_argument("--expected-max-workers", type=int, choices=(2, 3), default=3)
    p.add_argument("--topic", default="video-jobs")
    p.add_argument("--lag-threshold", type=int, default=2, help="KEDA lagThreshold")
    p.add_argument("--output", type=Path)
    a = p.parse_args()
    if a.burst_jobs < 1 or a.burst_concurrency < 1 or a.trickle_interval < 0:
        p.error("--burst-jobs and --burst-concurrency must be >= 1 and --trickle-interval >= 0")
    return a


def main() -> int:
    args = parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    output_dir = Path(RESULTS_DIR) / "worker-autoscaling"
    output_dir.mkdir(parents=True, exist_ok=True)
    output = args.output or output_dir / (
        f"worker-scale-down-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:8]}.json")
    runner = Runner(args)
    try:
        result = runner.run()
    except Exception as exc:  # noqa: BLE001
        LOG.exception("Experiment aborted")
        result = {"experiment": "worker-scale-down", "finished_at": now(), "result": "ERROR",
                  "error": repr(exc), "samples": runner.samples, "jobs": runner.jobs,
                  "errors": runner.errors}
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(result, indent=2, default=str) + "\n")
    print(json.dumps({k: result.get(k) for k in (
        "experiment", "result", "questions", "summary", "timeline", "removed_pods",
        "redelivered_jobs", "error")}, indent=2, default=str))
    print(f"\nResult written to: {output}")
    return {"PASSED": 0, "FAILED": 1, "INCONCLUSIVE": 2}.get(result["result"], 3)


if __name__ == "__main__":
    raise SystemExit(main())
