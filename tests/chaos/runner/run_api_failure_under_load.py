#!/usr/bin/env python3
"""Take the REST API down while video jobs are being submitted.

Tests the separation between the API submission layer and the asynchronous
pipeline (Kafka + ffmpeg workers):

  Q1 existing jobs keep processing while the API is unavailable
  Q2 new submissions fail cleanly (fast, explicit error, no hang)
  Q3 the API recovers without Kafka or the workers being restarted
  Q4 jobs submitted after recovery are processed correctly
  Q5 no accepted submission is lost

Timeline:
  pre-failure uploads -> wait for a PROCESSING job -> Chaos Mesh pod-failure on
  the API pod(s) for a fixed duration (uploads keep flowing) -> wait for the API
  to answer again -> post-recovery uploads -> drain every accepted job ->
  verify outputs and reconcile accepted uploads against the Kafka topic.

The API is taken down with a PodChaos "pod-failure" (the container is replaced
by a pause container for the duration, the pod itself is kept). This keeps a
``kubectl port-forward`` tunnel to the pod usable after recovery, which a
pod-kill would not.

Run from repository root:
  python tests/chaos/runner/run_api_failure_under_load.py
"""
from __future__ import annotations
import argparse
import concurrent.futures
import json
import os
import re
import statistics
import subprocess
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

import requests
from tests.config import API_URL, CHAOS_NAMESPACE, K8S_NAMESPACE, RESULTS_DIR, VIDEO_DIR

JOBS_BEFORE_FAILURE = 6
JOBS_AFTER_RECOVERY = 5
UPLOAD_INTERVAL = 2.0
OUTAGE_SECONDS = 45
STATUS_POLL_INTERVAL = 0.5
PROBE_INTERVAL = 0.5
PROBE_INTERVAL_OUTAGE = 4.0       # slow probing while the API is down; the node rate-limits its refusals
PROBE_TIMEOUT = 2.0
CONNECT_TIMEOUT = 5
HTTP_TIMEOUT = 15
CLEAN_FAILURE_MAX_SECONDS = 5.0   # slower than this is a "hang", not a clean failure
API_RECOVERY_TIMEOUT = 120
JOB_TIMEOUT = 600
CHAOS_TIMEOUT = 60
KAFKA_MONITOR_INTERVAL = 8.0
POD_MONITOR_INTERVAL = 1.0
LOG_MONITOR_INTERVAL = 3.0
MAX_INFLIGHT_UPLOADS = 64         # must exceed (read timeout / upload interval) or hangs queue uploads
API_LABEL = "app=rest-api"        # label of the REST API pods (override: --api-label)
WORKER_LABEL = "app=ffmpeg-worker"
BROKER_CLI_POD = os.getenv("BROKER_CLI_POD", "kafka-broker-0")
KAFKA_POD_SELECTOR = os.getenv("KAFKA_POD_SELECTOR", "app=kafka-portable")
KAFKA_GROUP = "ffmpeg-workers"
KAFKA_BOOTSTRAP = "kafka:9092"
CHAOS_NAME = "api-failure-under-load"
TERMINAL = ("COMPLETED", "FAILED")
CLEAN_OUTCOMES = ("connection_refused", "connection_dropped", "http_unavailable")


# ---------------------------------------------------------------- helpers
def now() -> str:
    return datetime.now(timezone.utc).isoformat()


def run(cmd: list[str], timeout: int = 30, input_text: str | None = None,
        check: bool = True) -> subprocess.CompletedProcess[str]:
    p = subprocess.run(cmd, input=input_text, text=True, capture_output=True,
                       timeout=timeout)
    if check and p.returncode:
        raise RuntimeError(f"{' '.join(cmd)} failed: {p.stderr.strip() or p.stdout.strip()}")
    return p


def kubectl_json(args: list[str]) -> dict[str, Any]:
    return json.loads(run(["kubectl", *args]).stdout)


_TS = re.compile(r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(\.\d+)?(Z|[+-]\d{2}:\d{2})?")


def parse_ts(value: str | None) -> datetime | None:
    """Parse an RFC3339 timestamp found anywhere in ``value`` (ns precision ok)."""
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


def pod_info(pod: dict[str, Any]) -> dict[str, Any]:
    md, st = pod.get("metadata", {}), pod.get("status", {})
    ready = any(c.get("type") == "Ready" and c.get("status") == "True"
                for c in st.get("conditions", []))
    restarts = sum(c.get("restartCount", 0) for c in st.get("containerStatuses") or [])
    return {"name": md.get("name"), "uid": md.get("uid"),
            "phase": st.get("phase"), "ready": ready, "restarts": restarts,
            "node": pod.get("spec", {}).get("nodeName"),
            "created_at": md.get("creationTimestamp")}


def pods_by_label(label: str) -> list[dict[str, Any]]:
    return kubectl_json(["get", "pods", "-n", K8S_NAMESPACE, "-l", label,
                         "-o", "json"]).get("items", [])


def snapshot_pods(api_label: str) -> dict[str, list[dict[str, Any]]]:
    brokers = pods_by_label(KAFKA_POD_SELECTOR)
    return {"api": [pod_info(p) for p in pods_by_label(api_label)],
            "workers": [pod_info(p) for p in pods_by_label(WORKER_LABEL)],
            "kafka": [pod_info(p) for p in brokers]}


def choose_video(value: str | None) -> Path:
    if value:
        path = Path(value)
        if not path.is_file():
            raise FileNotFoundError(path)
        return path
    preferred = Path(VIDEO_DIR) / "video.mp4"
    if preferred.is_file():
        return preferred
    choices = sorted(Path(VIDEO_DIR).glob("*.mp4"))
    if not choices:
        raise FileNotFoundError(f"No MP4 in {VIDEO_DIR}; pass --video PATH")
    return choices[0]


# ---------------------------------------------------------------- timeline
class Timeline:
    """Monotonic marks that decide which phase an upload belongs to."""

    def __init__(self, outage_seconds: float):
        self.outage_seconds = outage_seconds
        self.apply_started: float | None = None
        self.injected: float | None = None
        self.nominal_end: float | None = None
        self.recovered: float | None = None
        self.wall: dict[str, datetime] = {}

    def phase_at(self, t: float) -> str:
        if self.apply_started is None or t < self.apply_started:
            return "pre_injection"
        if self.injected is None or t < self.injected:
            return "injection_transition"
        if self.nominal_end is None or t < self.nominal_end:
            return "outage"
        if self.recovered is None or t < self.recovered:
            return "recovery_transition"
        return "post_recovery"


# ---------------------------------------------------------------- uploads
def classify_outcome(http_status: int | None, job_id: str | None,
                     exc: BaseException | None) -> tuple[str, bool]:
    """Return (outcome, ambiguous). Ambiguous = the server may still have accepted it."""
    if exc is not None:
        if isinstance(exc, requests.exceptions.ConnectTimeout):
            return "hang", False
        if isinstance(exc, requests.exceptions.ReadTimeout):
            return "hang", True
        if isinstance(exc, requests.exceptions.ConnectionError):
            if "refused" in repr(exc).lower():
                return "connection_refused", False
            return "connection_dropped", True
        if isinstance(exc, requests.exceptions.Timeout):
            return "hang", True
        return "client_error", True
    if http_status == 202:
        return ("accepted", False) if job_id else ("accepted_without_id", True)
    if http_status in (502, 503, 504):
        return "http_unavailable", True
    if http_status is not None and 500 <= http_status < 600:
        return "server_error", True
    if http_status is not None and 400 <= http_status < 500:
        return "rejected_4xx", False
    return "unexpected_response", True


def is_clean_failure(rec: dict[str, Any], max_seconds: float) -> bool:
    return (rec.get("outcome") in CLEAN_OUTCOMES
            and rec.get("upload_latency_seconds", 1e9) <= max_seconds)


def upload(video: Path, sequence: int, phase: str, scheduled_at: str) -> dict[str, Any]:
    """``phase`` is fixed when the upload is *scheduled*, not when a thread picks it up."""
    started = time.monotonic()
    record: dict[str, Any] = {"sequence": sequence, "scheduled_at": scheduled_at,
                              "submitted_at": now(), "phase": phase}
    exc: BaseException | None = None
    http_status, job_id = None, None
    try:
        with video.open("rb") as f:
            r = requests.post(
                f"{API_URL.rstrip('/')}/upload",
                files={"file": (video.name, f, "video/mp4")},
                timeout=(CONNECT_TIMEOUT, HTTP_TIMEOUT),
            )
        http_status = r.status_code
        try:
            body = r.json()
        except ValueError:
            body = {}
        if not isinstance(body, dict):
            body = {}
        if http_status == 202 and body.get("job_id"):
            job_id = str(body["job_id"])
            record["status"] = body.get("status", "PENDING")
        else:
            record["error"] = str(body.get("detail", r.text[:300]))
    except Exception as e:  # noqa: BLE001 - every failure is data here
        exc = e
        record["exception"] = type(e).__name__
        record["error"] = repr(e)[:300]
    record["upload_latency_seconds"] = round(time.monotonic() - started, 3)
    record["finished_at"] = now()
    record["http_status"] = http_status
    record["outcome"], record["ambiguous"] = classify_outcome(http_status, job_id, exc)
    record["accepted"] = record["outcome"] == "accepted"
    if job_id:
        record["job_id"] = job_id
    return record


class Uploader:
    def __init__(self, video: Path, timeline: Timeline,
                 on_accepted: Callable[[dict[str, Any]], None]):
        self.video, self.timeline, self.on_accepted = video, timeline, on_accepted
        self.records: list[dict[str, Any]] = []
        self._lock = threading.Lock()
        self._seq = 0
        self._pool = concurrent.futures.ThreadPoolExecutor(max_workers=MAX_INFLIGHT_UPLOADS)
        self._futures: list[concurrent.futures.Future] = []

    def _next(self) -> int:
        with self._lock:
            self._seq += 1
            return self._seq

    def _do(self, seq: int, phase: str, scheduled_at: str) -> dict[str, Any]:
        rec = upload(self.video, seq, phase, scheduled_at)
        with self._lock:
            self.records.append(rec)
        if rec["accepted"]:
            self.on_accepted(rec)
        return rec

    def submit_sync(self) -> dict[str, Any]:
        return self._do(self._next(), self.timeline.phase_at(time.monotonic()), now())

    def submit_async(self) -> None:
        phase = self.timeline.phase_at(time.monotonic())
        self._futures.append(self._pool.submit(self._do, self._next(), phase, now()))

    def wait(self, timeout: float) -> None:
        concurrent.futures.wait(self._futures, timeout=timeout)
        self._pool.shutdown(wait=False)


# ---------------------------------------------------------------- API probe
def probe_once() -> tuple[bool, str]:
    """Reachable = the API health endpoint returned HTTP 200."""
    try:
        r = requests.get(f"{API_URL.rstrip('/')}/healthz", timeout=PROBE_TIMEOUT)
        return r.status_code == 200, f"HTTP {r.status_code}"
    except Exception as exc:  # noqa: BLE001
        return False, type(exc).__name__


class ApiProbe(threading.Thread):
    """Independent availability probe; records up/down transitions."""

    def __init__(self, timeline: Timeline, stop: threading.Event):
        super().__init__(name="api-probe", daemon=True)
        self.timeline, self.stop_event = timeline, stop
        self.up: bool | None = None
        self.transitions: list[dict[str, Any]] = []
        self.failures_during_outage = 0
        self.down_observed = threading.Event()
        self.recovered_event = threading.Event()

    def run(self) -> None:
        tl = self.timeline
        while not self.stop_event.is_set():
            ok, detail = probe_once()
            t = time.monotonic()
            if ok != self.up:
                self.transitions.append({"at": now(), "up": ok, "detail": detail})
                self.up = ok
            if tl.injected is not None and t >= tl.injected and not ok:
                self.failures_during_outage += 1
                self.down_observed.set()
            if (ok and tl.nominal_end is not None and t >= tl.nominal_end
                    and self.down_observed.is_set() and tl.recovered is None):
                tl.recovered = t
                tl.wall["recovered"] = datetime.now(timezone.utc)
                self.recovered_event.set()
            # Every request to a Service without endpoints makes the node send a rate-limited
            # ICMP refusal; probing fast would distort the submission results. Slow down until
            # the nominal end of the outage, then probe fast to time the recovery.
            outage_cadence = (tl.apply_started is not None
                              and (tl.nominal_end is None or time.monotonic() < tl.nominal_end))
            self.stop_event.wait(PROBE_INTERVAL_OUTAGE if outage_cadence else PROBE_INTERVAL)


# ---------------------------------------------------------------- job status
def get_status(job_id: str) -> tuple[str, dict[str, Any] | None, str | None]:
    try:
        r = requests.get(f"{API_URL.rstrip('/')}/status/{job_id}", timeout=HTTP_TIMEOUT)
        if r.status_code == 200:
            return job_id, r.json(), None
        return job_id, None, f"HTTP {r.status_code}: {r.text[:150]}"
    except Exception as exc:  # noqa: BLE001
        return job_id, None, repr(exc)


def verify_output(job_id: str) -> dict[str, Any]:
    try:
        with requests.get(f"{API_URL.rstrip('/')}/get/{job_id}", stream=True,
                          timeout=HTTP_TIMEOUT) as r:
            if r.status_code != 200:
                return {"valid": False, "http_status": r.status_code,
                        "error": r.text[:150]}
            size, first = 0, b""
            for chunk in r.iter_content(1024 * 1024):
                if chunk:
                    if not first:
                        first = chunk[:16]
                    size += len(chunk)
            return {"valid": size > 0 and first.startswith(b"\x1aE\xdf\xa3"), "http_status": r.status_code,
                    "size_bytes": size,
                    "webm_signature": first.startswith(b"\x1aE\xdf\xa3")}
    except Exception as exc:  # noqa: BLE001
        return {"valid": False, "error": repr(exc)}


# ---------------------------------------------------------------- chaos
def apply_pod_failure(pod_names: list[str], duration_s: int) -> None:
    """Fail exactly the API pods seen at baseline for a fixed duration."""
    manifest = {
        "apiVersion": "chaos-mesh.org/v1alpha1",
        "kind": "PodChaos",
        "metadata": {"name": CHAOS_NAME, "namespace": CHAOS_NAMESPACE},
        "spec": {
            "action": "pod-failure", "mode": "all", "duration": f"{int(duration_s)}s",
            "selector": {"namespaces": [K8S_NAMESPACE],
                         "pods": {K8S_NAMESPACE: pod_names}},
        },
    }
    run(["kubectl", "apply", "-f", "-"], input_text=json.dumps(manifest))


def chaos_state() -> dict[str, Any]:
    p = run(["kubectl", "get", "podchaos", CHAOS_NAME, "-n", CHAOS_NAMESPACE,
             "-o", "json"], check=False)
    if p.returncode:
        return {"exists": False}
    obj = json.loads(p.stdout)
    conditions = obj.get("status", {}).get("conditions", [])
    return {
        "exists": True,
        "conditions": [{"type": c.get("type"), "status": c.get("status"),
                        "reason": c.get("reason")} for c in conditions],
        "all_injected": any(c.get("type") == "AllInjected" and c.get("status") == "True"
                            for c in conditions),
        "all_recovered": any(c.get("type") == "AllRecovered" and c.get("status") == "True"
                             for c in conditions),
    }


def wait_chaos(key: str, timeout: float) -> tuple[bool, dict[str, Any]]:
    deadline = time.monotonic() + timeout
    state: dict[str, Any] = {}
    while time.monotonic() < deadline:
        state = chaos_state()
        if state.get(key):
            return True, state
        time.sleep(0.5)
    return False, state


# ---------------------------------------------------------------- kafka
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


def kafka_group_sample() -> dict[str, Any]:
    p = run([
        "kubectl", "exec", "-n", K8S_NAMESPACE, BROKER_CLI_POD, "-c", "kafka", "--",
        "/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", KAFKA_BOOTSTRAP,
        "--describe", "--group", KAFKA_GROUP,
    ], timeout=25, check=False)
    return {"timestamp": now(), "returncode": p.returncode,
            "rows": parse_group_output(p.stdout),
            "output": p.stdout.strip()[:4000], "error": p.stderr.strip()[:300]}


def topic_end_offset(topic: str, group_rows: list[dict[str, Any]]) -> tuple[int | None, str]:
    """Total messages ever written to the topic (sum of partition end offsets)."""
    p = run(["kubectl", "exec", "-n", K8S_NAMESPACE, BROKER_CLI_POD, "-c", "kafka", "--",
             "/opt/kafka/bin/kafka-get-offsets.sh", "--bootstrap-server", KAFKA_BOOTSTRAP,
             "--topic", topic, "--time", "-1"], timeout=25, check=False)
    if p.returncode == 0:
        values = [int(line.rsplit(":", 1)[1]) for line in p.stdout.splitlines()
                  if line.count(":") >= 2 and line.rsplit(":", 1)[1].strip().isdigit()]
        if values:
            return sum(values), "kafka-get-offsets"
    return sum_field(group_rows, topic, "log_end"), "consumer-group LOG-END-OFFSET"


# ---------------------------------------------------------------- analysis
def reconcile_kafka(accepted: int, ambiguous: int, delta: int | None) -> dict[str, Any]:
    """Compare 202-accepted uploads with messages that reached the jobs topic."""
    if delta is None:
        return {"status": "SKIPPED", "explanation": "Kafka offsets were not available."}
    base = {"accepted_uploads": accepted, "ambiguous_uploads": ambiguous,
            "topic_messages_added": delta}
    if delta < accepted:
        return {**base, "status": "LOST_SUBMISSIONS", "missing": accepted - delta,
                "explanation": "More uploads were acknowledged (202) than messages reached the topic."}
    if delta == accepted:
        return {**base, "status": "EXACT_MATCH",
                "explanation": "Every acknowledged upload produced exactly one message."}
    if delta <= accepted + ambiguous:
        return {**base, "status": "AMBIGUOUS_UPLOADS_REACHED_KAFKA", "extra": delta - accepted,
                "explanation": "Extra messages are consistent with uploads whose response was lost "
                               "(timeout / dropped connection) but which the server did accept."}
    return {**base, "status": "EXTRA_MESSAGES_UNEXPLAINED", "extra": delta - accepted,
            "explanation": "More messages than uploads; likely retries or republishing. Informational."}


def pod_changes(before: list[dict[str, Any]], after: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Baseline pods that vanished, were replaced, or restarted a container."""
    after_by_uid = {p["uid"]: p for p in after}
    changes = []
    for p in before:
        a = after_by_uid.get(p["uid"])
        if a is None:
            changes.append({"name": p["name"], "change": "pod replaced or removed"})
        elif a["restarts"] != p["restarts"]:
            changes.append({"name": p["name"], "change": "container restarted",
                            "restarts_before": p["restarts"], "restarts_after": a["restarts"]})
    return changes


def analyse(*, uploads: list[dict[str, Any]], jobs: dict[str, dict[str, Any]],
            checks: dict[str, dict[str, Any]], walls: dict[str, datetime],
            log_events: list[dict[str, Any]], kafka: dict[str, Any],
            pods_before: dict[str, list], pods_after: dict[str, list],
            outage_effective: bool, api_recovered: bool, post_expected: int,
            clean_max: float) -> dict[str, Any]:
    inj, rec = walls.get("injected"), walls.get("recovered") or walls.get("nominal_end")
    accepted = [u for u in uploads if u["outcome"] == "accepted"]
    detail: dict[str, Any] = {}

    # Q1 - existing jobs keep processing while the API is down
    pre_ids = {j for j, s in jobs.items() if s.get("phase") == "pre_injection"}
    events = [dict(e, _ts=parse_ts(e.get("log_timestamp"))) for e in log_events]
    committed_before = {e["job_id"] for e in events if e["kind"] == "commit"
                        and e["_ts"] and inj and e["_ts"] < inj}
    unfinished = pre_ids - committed_before
    in_window = [e for e in events if e["job_id"] in pre_ids and e["_ts"]
                 and inj and rec and inj <= e["_ts"] <= rec]
    status_in_window = []
    for j in pre_ids:
        upd = parse_ts(jobs[j].get("latest_updated_at"))
        if (jobs[j].get("latest_status") == "COMPLETED" and upd and inj and rec
                and inj <= upd <= rec):
            status_in_window.append(j)
    cur_a, cur_b = kafka.get("current_at_injection"), kafka.get("current_at_recovery")
    offset_advanced = cur_a is not None and cur_b is not None and cur_b > cur_a
    progress = bool(in_window) or bool(status_in_window) or offset_advanced
    pre_not_completed = [j for j in pre_ids if jobs[j].get("latest_status") != "COMPLETED"]
    if not unfinished:
        q1 = None
    else:
        q1 = progress and not pre_not_completed
    detail["Q1"] = {
        "pre_injection_jobs": len(pre_ids), "unfinished_at_injection": len(unfinished),
        "worker_log_events_in_window": len(in_window),
        "commits_in_window": sum(e["kind"] == "commit" for e in in_window),
        "status_completions_in_window": len(status_in_window),
        "kafka_current_offset_advanced": offset_advanced,
        "pre_injection_jobs_not_completed": pre_not_completed,
        "worker_log_events_seen_total": len(events),
        "note": (None if events else
                 "No worker log events matched; check the 'Processing job' / "
                 "'COMPLETED and committed job' log patterns."),
    }

    # Q2 - new submissions fail cleanly
    outage_up = [u for u in uploads if u["phase"] == "outage"]
    failing = [u for u in outage_up if u["outcome"] != "accepted"]
    unclean = [u for u in failing if not is_clean_failure(u, clean_max)]
    lat = [u["upload_latency_seconds"] for u in failing]
    q2 = None if (not outage_effective or not failing) else not unclean
    trans_unclean = [u for u in uploads if u["phase"] in ("recovery_transition",)
                     and u["outcome"] != "accepted" and not is_clean_failure(u, clean_max)]
    detail["Q2"] = {
        "outage_uploads": len(outage_up), "failed": len(failing),
        "accepted_during_outage": len(outage_up) - len(failing),
        "unclean": [{"sequence": u["sequence"], "outcome": u["outcome"],
                     "latency": u["upload_latency_seconds"]} for u in unclean],
        "failure_latency_seconds": {"median": statistics.median(lat) if lat else None,
                                    "max": max(lat) if lat else None},
        "clean_failure_max_seconds": clean_max,
        "recovery_transition_unclean": len(trans_unclean),
    }

    # Q3 - API recovered, Kafka and workers untouched
    worker_changes = pod_changes(pods_before["workers"], pods_after["workers"])
    kafka_changes = pod_changes(pods_before["kafka"], pods_after["kafka"])
    q3 = api_recovered and not worker_changes and not kafka_changes
    detail["Q3"] = {
        "api_recovered": api_recovered, "worker_changes": worker_changes,
        "kafka_changes": kafka_changes,
        "api_pod_changes": pod_changes(pods_before["api"], pods_after["api"]),
        "new_worker_pods": [p["name"] for p in pods_after["workers"]
                            if p["uid"] not in {b["uid"] for b in pods_before["workers"]}],
    }

    # Q4 - jobs submitted after recovery are processed correctly
    post = [u for u in uploads if u["phase"] == "post_recovery"]
    post_ids = [u["job_id"] for u in post if u["outcome"] == "accepted"]
    good = [j for j in post_ids if jobs[j].get("latest_status") == "COMPLETED"
            and checks.get(j, {}).get("valid")]
    q4 = (api_recovered and len(post) == post_expected and len(post_ids) == len(post)
          and bool(post_ids) and len(good) == len(post_ids))
    detail["Q4"] = {"post_uploads": len(post), "accepted": len(post_ids),
                    "completed_with_valid_output": len(good), "expected": post_expected}

    # Q5 - nothing accepted is lost
    missing = [j for j, s in jobs.items() if s.get("final_lookup") == "NOT_FOUND"]
    nonterminal = [j for j, s in jobs.items() if s.get("latest_status") not in TERMINAL]
    no_id = [u["sequence"] for u in uploads if u["outcome"] == "accepted_without_id"]
    ambiguous = sum(1 for u in uploads if u.get("ambiguous") and u["outcome"] != "accepted")
    recon = reconcile_kafka(len(accepted), ambiguous, kafka.get("delta"))
    q5 = None if not api_recovered else (
        not missing and not nonterminal and not no_id
        and len(jobs) == len(accepted)
        and all(
            s.get("latest_status") == "COMPLETED"
            and s.get("final_lookup") == "OK"
            and checks.get(j, {}).get("valid")
            for j, s in jobs.items()
        )
        and recon["status"] in (
            "EXACT_MATCH",
            "AMBIGUOUS_UPLOADS_REACHED_KAFKA",
            "SKIPPED"
        ))
    if q5 and recon["status"] == "SKIPPED":
        q5 = None
    detail["Q5"] = {"accepted": len(accepted), "not_found_after_recovery": missing,
                    "nonterminal": nonterminal, "accepted_without_job_id": no_id,
                    "kafka_reconciliation": recon}

    questions = {"Q1_existing_jobs_keep_processing": q1,
                 "Q2_new_submissions_fail_cleanly": q2,
                 "Q3_api_recovers_without_kafka_worker_restart": q3,
                 "Q4_post_recovery_jobs_processed": q4,
                 "Q5_no_accepted_submission_lost": q5}
    if not outage_effective:
        questions = {k: None for k in questions}
    if any(v is False for v in questions.values()):
        result = "FAILED"
    elif any(v is None for v in questions.values()):
        result = "INCONCLUSIVE"
    else:
        result = "PASSED"
    failed_jobs = [j for j, s in jobs.items() if s.get("latest_status") == "FAILED"]
    return {"application_result": result, "questions": questions, "detail": detail,
            "summary": {"submitted": len(uploads), "accepted": len(accepted),
                        "not_accepted": len(uploads) - len(accepted),
                        "completed": sum(s.get("latest_status") == "COMPLETED" for s in jobs.values()),
                        "failed": len(failed_jobs), "nonterminal": len(nonterminal),
                        "outage_effective": outage_effective}}


# ---------------------------------------------------------------- main
def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--video")
    ap.add_argument("--pre-jobs", type=int, default=JOBS_BEFORE_FAILURE,
                    help="jobs submitted before the failure (keep enough in flight)")
    ap.add_argument("--post-jobs", type=int, default=JOBS_AFTER_RECOVERY)
    ap.add_argument("--outage-seconds", type=int, default=OUTAGE_SECONDS)
    ap.add_argument("--upload-interval", type=float, default=UPLOAD_INTERVAL)
    ap.add_argument("--job-timeout", type=int, default=JOB_TIMEOUT)
    ap.add_argument("--recovery-timeout", type=int, default=API_RECOVERY_TIMEOUT)
    ap.add_argument("--clean-failure-max", type=float, default=CLEAN_FAILURE_MAX_SECONDS,
                    help="a failed submission slower than this counts as a hang")
    ap.add_argument("--api-label", default=API_LABEL, help="label selector of the API pods")
    ap.add_argument("--jobs-topic", help="Kafka topic receiving submitted jobs "
                    "(default: the single topic consumed by the worker group)")
    ap.add_argument("--skip-kafka-reconcile", action="store_true")
    args = ap.parse_args()
    if args.pre_jobs < 1 or args.post_jobs < 1 or args.outage_seconds < 5:
        ap.error("--pre-jobs and --post-jobs must be >= 1 and --outage-seconds >= 5")

    video = choose_video(args.video)
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
    outdir = Path(RESULTS_DIR) / f"api-failure-under-load-{run_id}"
    outdir.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()

    result: dict[str, Any] = {
        "experiment": "api-failure-under-load", "run_id": run_id,
        "started_at": now(), "api_url": API_URL, "video": str(video),
        "configuration": {
            "pre_jobs": args.pre_jobs, "post_jobs": args.post_jobs,
            "outage_seconds": args.outage_seconds,
            "upload_interval_seconds": args.upload_interval,
            "clean_failure_max_seconds": args.clean_failure_max,
            "api_recovery_timeout_seconds": args.recovery_timeout,
            "job_timeout_seconds": args.job_timeout, "api_label": args.api_label,
            "kafka_group": KAFKA_GROUP, "chaos_action": "pod-failure",
            "probe_interval_outage_seconds": PROBE_INTERVAL_OUTAGE,
            "status_polling_paused_during_outage": True,
        },
        "pods_before": {}, "pods_after": {}, "uploads": [], "job_observations": {},
        "pod_events": [], "kafka_group_observations": [], "worker_log_events": [],
        "api_probe_transitions": [], "chaos": {}, "kafka": {}, "result": "NOT_RUN",
    }
    stop = threading.Event()
    lock = threading.Lock()
    jobs: dict[str, dict[str, Any]] = {}
    monitor_errors: list[str] = []
    threads: list[threading.Thread] = []
    timeline = Timeline(args.outage_seconds)
    probe = ApiProbe(timeline, stop)
    outage_effective = True
    api_recovered = False
    chaos_recovered = False
    chaos_apply_attempted = False
    uploader: Uploader | None = None

    def err(msg: str) -> None:
        if len(monitor_errors) < 100:
            monitor_errors.append(msg)

    def register(rec: dict[str, Any]) -> None:
        with lock:
            jobs[rec["job_id"]] = {
                "sequence": rec["sequence"], "phase": rec["phase"],
                "submitted_at": rec["submitted_at"], "latest_status": "PENDING",
                "latest_updated_at": None, "transitions": []}

    def record_status(jid: str, payload: dict[str, Any], extra: dict[str, Any] | None = None):
        status, updated = payload.get("status", "UNKNOWN"), payload.get("updated_at")
        with lock:
            state = jobs.get(jid)
            if state is None:
                return
            if status != state["latest_status"] or updated != state["latest_updated_at"]:
                state["transitions"].append({
                    "observed_at": now(), "status": status, "status_updated_at": updated,
                    "conversion_failures": payload.get("conversion_failures"), **(extra or {})})
            state["latest_status"], state["latest_updated_at"] = status, updated

    def status_monitor() -> None:
        """Poll job statuses; failures while the API is down are expected."""
        with concurrent.futures.ThreadPoolExecutor(max_workers=12) as pool:
            while not stop.is_set():
                if timeline.apply_started is not None and timeline.recovered is None:
                    # API is (about to be) down: polling it would only add load against a
                    # Service with no endpoint. Job progress is observed via logs/Kafka instead.
                    stop.wait(STATUS_POLL_INTERVAL)
                    continue
                with lock:
                    ids = [j for j, s in jobs.items() if s["latest_status"] not in TERMINAL]
                for jid, payload, error in pool.map(get_status, ids):
                    if payload is not None:
                        record_status(jid, payload)
                    elif error:
                        err(f"status {jid}: {error}")
                stop.wait(STATUS_POLL_INTERVAL)

    def pod_monitor() -> None:
        last = None
        while not stop.is_set():
            try:
                snap = snapshot_pods(args.api_label)
                sig = tuple(sorted((g, p["name"], p["uid"], p["phase"], p["ready"], p["restarts"])
                                   for g, pods in snap.items() for p in pods))
                if sig != last:
                    result["pod_events"].append({"observed_at": now(), "pods": snap})
                    last = sig
            except Exception as exc:  # noqa: BLE001
                err(f"pod monitor: {exc!r}")
            stop.wait(POD_MONITOR_INTERVAL)

    def kafka_monitor() -> None:
        while not stop.is_set():
            try:
                result["kafka_group_observations"].append(kafka_group_sample())
            except Exception as exc:  # noqa: BLE001
                err(f"Kafka monitor: {exc!r}")
            stop.wait(KAFKA_MONITOR_INTERVAL)

    def log_monitor() -> None:
        """Out-of-band job progress: worker log lines carry the job id and a timestamp."""
        seen: set[tuple[Any, str]] = set()
        while not stop.is_set():
            try:
                with lock:
                    ids = list(jobs)
                for pod in pods_by_label(WORKER_LABEL):
                    info = pod_info(pod)
                    if info["phase"] != "Running":
                        continue
                    logs = run(["kubectl", "logs", "-n", K8S_NAMESPACE, info["name"],
                                "--all-containers=true", "--prefix=true", "--timestamps=true",
                                "--since=3m"], timeout=20, check=False)
                    for line in (logs.stdout + "\n" + logs.stderr).splitlines():
                        if "COMPLETED and committed job" in line:
                            kind = "commit"
                        elif "Processing job" in line:
                            kind = "processing"
                        else:
                            continue
                        jid = next((j for j in ids if j in line), None)
                        if jid is None or (info["uid"], line) in seen:
                            continue
                        seen.add((info["uid"], line))
                        ts = parse_ts(line)
                        result["worker_log_events"].append({
                            "job_id": jid, "kind": kind, "pod": info["name"],
                            "pod_uid": info["uid"], "observed_at": now(),
                            "log_timestamp": ts.isoformat() if ts else None,
                            "line": line.strip()[:300]})
            except Exception as exc:  # noqa: BLE001
                err(f"log monitor: {exc!r}")
            stop.wait(LOG_MONITOR_INTERVAL)

    def kafka_snapshot(tag: str) -> int | None:
        sample = kafka_group_sample()
        sample["tag"] = tag
        result["kafka_group_observations"].append(sample)
        return sum_field(sample["rows"], result["kafka"].get("topic", ""), "current")

    try:
        # ---- preflight
        before = snapshot_pods(args.api_label)
        result["pods_before"] = before
        for group in ("api", "workers", "kafka"):
            if not any(p["ready"] for p in before[group]):
                raise RuntimeError(f"No Ready {group} pod at experiment start "
                                   f"(api label: {args.api_label}).")
        if chaos_state().get("exists"):
            raise RuntimeError(f"PodChaos {CHAOS_NAME} already exists; inspect it first.")
        ok, detail = probe_once()
        if not ok:
            raise RuntimeError(f"API not reachable at {API_URL} before the experiment ({detail}). "
                               "Is the port-forward running?")

        if not args.skip_kafka_reconcile:
            sample = kafka_group_sample()
            topics = sorted({r["topic"] for r in sample["rows"]})
            topic = args.jobs_topic or (topics[0] if len(topics) == 1 else None)
            if sample["returncode"] or topic is None:
                raise RuntimeError(
                    "Cannot determine the Kafka jobs topic from group "
                    f"{KAFKA_GROUP} (topics seen: {topics}); pass --jobs-topic or "
                    f"--skip-kafka-reconcile. {sample['error']}")
            end_before, source = topic_end_offset(topic, sample["rows"])
            if end_before is None:
                raise RuntimeError(f"Cannot read end offsets of topic {topic}.")
            result["kafka"] = {"topic": topic, "end_offset_before": end_before,
                               "offset_source": source}

        # ---- background observers
        for target, name in ((status_monitor, "status-monitor"), (pod_monitor, "pod-monitor"),
                             (kafka_monitor, "kafka-monitor"), (log_monitor, "log-monitor")):
            t = threading.Thread(target=target, name=name, daemon=True)
            t.start()
            threads.append(t)
        probe.start()
        uploader = Uploader(video, timeline, register)

        # ---- phase 1: load before failure, wait for work to be in flight
        for n in range(args.pre_jobs):
            uploader.submit_sync()
            if n < args.pre_jobs - 1:
                time.sleep(args.upload_interval)
        if not jobs:
            raise RuntimeError("No jobs accepted before fault injection.")
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            with lock:
                if any(s["latest_status"] == "PROCESSING" for s in jobs.values()):
                    break
            time.sleep(0.25)
        else:
            raise RuntimeError("No job reached PROCESSING; no chaos injected.")

        # ---- phase 2: take the API down; keep submitting
        api_names = [p["name"] for p in before["api"]]
        timeline.apply_started = time.monotonic()
        timeline.wall["apply_started"] = datetime.now(timezone.utc)
        with lock:
            states_at_injection: dict[str, int] = {}
            for s in jobs.values():
                states_at_injection[s["latest_status"]] = states_at_injection.get(s["latest_status"], 0) + 1
        result["chaos"].update(target_api_pods=api_names, apply_started_at=now(),
                               job_states_at_injection=states_at_injection)
        chaos_apply_attempted = True
        apply_pod_failure(api_names, args.outage_seconds)
        injected, state = wait_chaos("all_injected", CHAOS_TIMEOUT)
        result["chaos"].update(injection_status=state)
        if not injected:
            raise RuntimeError("Chaos Mesh did not report AllInjected.")
        timeline.injected = time.monotonic()
        timeline.nominal_end = timeline.injected + args.outage_seconds
        timeline.wall["injected"] = datetime.now(timezone.utc)
        timeline.wall["nominal_end"] = (timeline.wall["injected"]
                                        + timedelta(seconds=args.outage_seconds))
        result["chaos"]["injection_confirmed_at"] = timeline.wall["injected"].isoformat()
        # Snapshots take ~10 s (kubectl exec); take them in the background so the upload
        # loop starts at injection time.
        snapshots: dict[str, int | None] = {}
        snap_threads: list[threading.Thread] = []

        def snapshot_in_background(tag: str) -> None:
            def work() -> None:
                try:
                    snapshots[tag] = kafka_snapshot(tag)
                except Exception as exc:  # noqa: BLE001
                    err(f"kafka snapshot {tag}: {exc!r}")
            th = threading.Thread(target=work, name=f"kafka-{tag}", daemon=True)
            th.start()
            snap_threads.append(th)

        if result["kafka"]:
            snapshot_in_background("at_injection")

        next_upload = time.monotonic()
        while True:
            t = time.monotonic()
            if t >= timeline.nominal_end:
                if probe.recovered_event.is_set():
                    break
                if not probe.down_observed.is_set():
                    outage_effective = False   # the API never became unreachable
                    timeline.recovered = t
                    timeline.wall["recovered"] = datetime.now(timezone.utc)
                    break
                if t >= timeline.nominal_end + args.recovery_timeout:
                    break
            if t >= next_upload:
                uploader.submit_async()
                next_upload = t + args.upload_interval
            time.sleep(0.1)

        # ---- phase 3: recovery
        api_recovered = timeline.recovered is not None
        result["chaos"].update(
            api_down_observed=probe.down_observed.is_set(),
            api_probe_failures_during_outage=probe.failures_during_outage,
            api_recovery_seconds=(round(max(0.0, timeline.recovered - timeline.nominal_end), 3)
                                  if api_recovered else None))
        if api_recovered:
            if result["kafka"]:
                snapshot_in_background("at_recovery")
            recovered, rstate = wait_chaos("all_recovered", args.recovery_timeout)
            chaos_recovered = recovered
            result["chaos"].update(recovery_confirmed=recovered, recovery_status=rstate)
        else:
            api_pods_now = [pod_info(p) for p in pods_by_label(args.api_label)]
            result["chaos"]["diagnosis"] = (
                "API did not answer within the recovery timeout. API pods Ready in cluster: "
                f"{[p['name'] for p in api_pods_now if p['ready']]}. If they are Ready, the "
                "kubectl port-forward tunnel is the likely culprit; restart it and rerun.")

        # ---- phase 4: load after recovery, then drain
        if api_recovered:
            for n in range(args.post_jobs):
                uploader.submit_sync()
                if n < args.post_jobs - 1:
                    time.sleep(args.upload_interval)
        uploader.wait(CONNECT_TIMEOUT + HTTP_TIMEOUT + 10)

        if api_recovered:
            with lock:
                expected = len(jobs)
            deadline = time.monotonic() + args.job_timeout
            while time.monotonic() < deadline:
                with lock:
                    done = sum(s["latest_status"] in TERMINAL for s in jobs.values())
                    expected = len(jobs)
                if done == expected:
                    break
                time.sleep(0.5)
        stop.set()
        for t in threads:
            t.join(timeout=10)
        probe.join(timeout=5)

        # ---- final refresh, output verification, reconciliation
        if api_recovered:
            with concurrent.futures.ThreadPoolExecutor(max_workers=20) as pool:
                for jid, payload, error in pool.map(get_status, list(jobs)):
                    if payload is None:
                        jobs[jid]["final_lookup"] = ("NOT_FOUND" if (error or "").startswith("HTTP 404")
                                                     else "UNREACHABLE")
                        err(f"final {jid}: {error}")
                    else:
                        jobs[jid]["final_lookup"] = "OK"
                        record_status(jid, payload, {"final_sample": True})
        checks = {jid: verify_output(jid) for jid, s in jobs.items()
                  if s["latest_status"] == "COMPLETED"} if api_recovered else {}

        kafka_info: dict[str, Any] = dict(result["kafka"])
        for th in snap_threads:
            th.join(timeout=60)
        kafka_info.update(current_at_injection=snapshots.get("at_injection"),
                          current_at_recovery=snapshots.get("at_recovery"))
        if result["kafka"]:
            final_sample = kafka_group_sample()
            end_after, _ = topic_end_offset(result["kafka"]["topic"], final_sample["rows"])
            kafka_info["end_offset_after"] = end_after
            kafka_info["delta"] = (None if end_after is None
                                   else end_after - result["kafka"]["end_offset_before"])
        else:
            kafka_info["delta"] = None
        result["kafka"] = kafka_info

        after = snapshot_pods(args.api_label)
        result["pods_after"] = after
        uploads = sorted(uploader.records, key=lambda u: u["sequence"])
        result["uploads"] = uploads
        result["job_observations"] = jobs
        result["api_probe_transitions"] = probe.transitions
        result["timeline"] = {k: v.isoformat() for k, v in timeline.wall.items()}
        result["output_checks"] = checks

        analysis = analyse(
            uploads=uploads, jobs=jobs, checks=checks, walls=timeline.wall,
            log_events=result["worker_log_events"], kafka=kafka_info,
            pods_before=before, pods_after=after, outage_effective=outage_effective,
            api_recovered=api_recovered, post_expected=args.post_jobs,
            clean_max=args.clean_failure_max)
        result.update(analysis)
        result["summary"]["chaos_mesh_all_recovered"] = chaos_recovered
        result["summary"]["monitor_errors_count"] = len(monitor_errors)
        result["monitor_errors"] = monitor_errors[:100]
        if not outage_effective:
            result["note"] = ("The API stayed reachable during the injected window, so nothing "
                              "was tested. Check --api-label and where API_URL points.")
        result["result"] = analysis["application_result"]

    except Exception as exc:  # noqa: BLE001
        result["result"] = "ERROR"
        result["error"] = repr(exc)
        result["monitor_errors"] = monitor_errors[:100]
    finally:
        stop.set()
        for t in threads:
            if t.is_alive():
                t.join(timeout=5)
        if chaos_apply_attempted:
            cleanup = run(["kubectl", "delete", "podchaos", CHAOS_NAME, "-n",
                           CHAOS_NAMESPACE, "--ignore-not-found=true",
                           "--wait=true", "--timeout=60s"], timeout=75, check=False)
            result["chaos_cleanup"] = {
                "returncode": cleanup.returncode, "stdout": cleanup.stdout.strip()[:1000],
                "stderr": cleanup.stderr.strip()[:1000], "completed_at": now()}
        result["finished_at"] = now()
        result["duration_seconds"] = round(time.monotonic() - started, 3)
        path = outdir / "result.json"
        path.write_text(json.dumps(result, indent=2, default=str))
        print(json.dumps({"experiment": result["experiment"], "result": result["result"],
                          "questions": result.get("questions"),
                          "chaos_api_recovery_seconds": result["chaos"].get("api_recovery_seconds"),
                          "kafka_reconciliation": (result.get("detail", {}).get("Q5", {})
                                                   .get("kafka_reconciliation")),
                          "result_file": str(path), "summary": result.get("summary", {}),
                          "note": result.get("note"), "error": result.get("error")},
                         indent=2, default=str))
    return {"PASSED": 0, "FAILED": 1, "INCONCLUSIVE": 2, "ERROR": 3}.get(result["result"], 3)


if __name__ == "__main__":
    raise SystemExit(main())