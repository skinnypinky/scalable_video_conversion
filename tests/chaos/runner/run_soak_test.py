#!/usr/bin/env python3
"""Extended soak test: steady load plus periodic bursts, looking for accumulated problems.

Run from the repository root:
  python -m tests.chaos.runner.run_soak_test                 # 4 hours
  python -m tests.chaos.runner.run_soak_test --duration-minutes 60

Load: a steady base trickle (one job every --base-interval seconds, enough to keep
1-2 workers busy) and, every --burst-every-minutes, a burst of --burst-jobs jobs so
KEDA scales up and back down again and again.

Questions answered:
  Q1 every submitted job completed with a valid output (no failed, lost or stuck jobs)
  Q2 no unexpected pod restarts or OOM kills (workers, REST API, Kafka)
  Q3 no latency drift: conversion time and quiet-time end-to-end latency in the last
     window stay within --drift-ratio of the first window
  Q4 Kafka lag recovered after every burst and the baseline lag did not creep upwards
  Q5 autoscaling kept working: every burst scaled workers up and back to one worker

Also reported (informational): Kafka consumer rebalances not explained by scaling,
error lines in worker logs, and gaps in monitoring (e.g. the laptop went to sleep).
Keep the machine awake for the whole run. A checkpoint file is written periodically
and Ctrl+C still produces a result from the data collected so far.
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

LOG = logging.getLogger("soak-test")
DEPLOYMENT = "ffmpeg-worker"
HPA = "keda-hpa-ffmpeg-scaler"
GROUPS = {"ffmpeg-worker": "workers", "rest-api": "api", "kafka-portable": "kafka"}
BROKER_CLI_POD = "kafka-broker-0"
KAFKA_GROUP = "ffmpeg-workers"
KAFKA_BOOTSTRAP = "kafka:9092"
WEBM_MAGIC = bytes.fromhex("1a45dfa3")
TERMINAL = {"COMPLETED", "FAILED", "ERROR"}
JOB_LINE = re.compile(r"(Processing job|COMPLETED and committed job):?\s+([0-9a-fA-F-]{8,})")
REBALANCE_LINE = re.compile(
    r"rebalanc|revok|partitions? assigned|joined group|heartbeat (failed|error)|"
    r"commit.{0,20}fail|CommitFailed|group coordinator|session timeout|max\.poll", re.I)
ERROR_LINE = re.compile(r"\b(traceback|exception|error|fatal|critical)\b", re.I)
KEEP_LINES = 300          # cap on stored rebalance / error lines (counts are exact)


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


def pct(values: list[float], q: float) -> float | None:
    s = sorted(values)
    if not s:
        return None
    k = (len(s) - 1) * q
    lo, hi = math.floor(k), math.ceil(k)
    return s[lo] if lo == hi else s[lo] + (s[hi] - s[lo]) * (k - lo)


def kubectl_json(*args: str) -> dict[str, Any]:
    p = subprocess.run(["kubectl", *args, "-o", "json"], check=True,
                       capture_output=True, text=True, timeout=30)
    return json.loads(p.stdout)


def list_pods() -> list[dict[str, Any]]:
    """Worker, REST API and Kafka pods with restart counts."""
    pods = []
    for pod in kubectl_json("get", "pods", "-n", K8S_NAMESPACE).get("items", []):
        md, st = pod.get("metadata", {}), pod.get("status", {})
        app = (md.get("labels") or {}).get("app")
        if app not in GROUPS or st.get("phase") == "Succeeded":
            continue
        statuses = st.get("containerStatuses") or []
        pods.append({
            "name": md.get("name"), "uid": md.get("uid"), "group": GROUPS[app],
            "phase": st.get("phase"),
            "ready": any(c.get("type") == "Ready" and c.get("status") == "True"
                         for c in st.get("conditions", [])),
            "restarts": sum(c.get("restartCount", 0) for c in statuses),
            "last_terminated_reasons": [r for r in (
                ((c.get("lastState") or {}).get("terminated") or {}).get("reason")
                for c in statuses) if r],
            "deletion_timestamp": md.get("deletionTimestamp")})
    return pods


def cluster_sample(pods: list[dict[str, Any]]) -> dict[str, Any]:
    dep = kubectl_json("get", "deployment", DEPLOYMENT, "-n", K8S_NAMESPACE)
    hs = kubectl_json("get", "hpa", HPA, "-n", K8S_NAMESPACE).get("status", {})
    workers = [p for p in pods if p["group"] == "workers"]
    health = {g: {"pods": sum(p["group"] == g for p in pods),
                  "ready": sum(p["group"] == g and p["ready"] for p in pods),
                  "restarts": sum(p["restarts"] for p in pods if p["group"] == g)}
              for g in GROUPS.values()}
    return {
        "timestamp": now(),
        "workers": {"desired_replicas": dep.get("spec", {}).get("replicas", 0),
                    "available_replicas": dep.get("status", {}).get("availableReplicas", 0),
                    "ready_replicas": sum(p["ready"] for p in workers)},
        "hpa": {"current_replicas": hs.get("currentReplicas"),
                "desired_replicas": hs.get("desiredReplicas")},
        "terminating": sum(1 for p in workers if p["deletion_timestamp"]),
        "health": health,
    }


def parse_group_output(text: str) -> list[dict[str, Any]]:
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
        idx = {c: cols.index(c) for c in ("TOPIC", "CURRENT-OFFSET", "LOG-END-OFFSET", "LAG")
               if c in cols}
        if len(parts) <= max(idx.values()):
            continue

        def num(col: str) -> int | None:
            v = parts[idx[col]] if col in idx else "-"
            return int(v) if v.lstrip("-").isdigit() and v != "-" else None

        rows.append({"topic": parts[idx["TOPIC"]], "current": num("CURRENT-OFFSET"),
                     "log_end": num("LOG-END-OFFSET"), "lag": num("LAG")})
    return rows


def kafka_lag_sample(topic: str) -> dict[str, Any]:
    p = subprocess.run(
        ["kubectl", "exec", "-n", K8S_NAMESPACE, BROKER_CLI_POD, "-c", "kafka", "--",
         "/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", KAFKA_BOOTSTRAP,
         "--describe", "--group", KAFKA_GROUP],
        capture_output=True, text=True, timeout=40)
    lags = [r["lag"] for r in parse_group_output(p.stdout)
            if r["topic"] == topic and r["lag"] is not None]
    return {"timestamp": now(), "returncode": p.returncode,
            "lag": sum(lags) if lags else None, "error": p.stderr.strip()[:200]}


# ---------------------------------------------------------------- analysis
def conversion_times(events: list[dict[str, Any]], job_ids: set[str]) -> dict[str, float]:
    """Seconds from 'Processing job' to the matching commit on the same pod."""
    per_job: dict[str, list[dict[str, Any]]] = {}
    for e in events:
        if e["kind"] in ("processing", "commit") and e["job_id"] in job_ids and e.get("_ts"):
            per_job.setdefault(e["job_id"], []).append(e)
    out = {}
    for job_id, es in per_job.items():
        es.sort(key=lambda e: e["_ts"])
        commit = next((e for e in es if e["kind"] == "commit"), None)
        if not commit:
            continue
        starts = [e for e in es if e["kind"] == "processing" and e["pod"] == commit["pod"]
                  and e["_ts"] <= commit["_ts"]]
        if starts:
            out[job_id] = (commit["_ts"] - starts[-1]["_ts"]).total_seconds()
    return out


def window_stats(jobs: list[dict[str, Any]], conv: dict[str, float],
                 kafka: list[dict[str, Any]], window_s: float, run_s: float) -> list[dict[str, Any]]:
    out = []
    for w in range(max(1, math.ceil(run_s / window_s))):
        lo, hi = w * window_s, (w + 1) * window_s
        js = [j for j in jobs if lo <= j["submitted_elapsed_seconds"] < hi]
        convs = [conv[j["job_id"]] for j in js if j.get("job_id") in conv]
        quiet = [j["terminal_elapsed_seconds"] - j["submitted_elapsed_seconds"] for j in js
                 if j.get("quiet") and j.get("status") == "COMPLETED"
                 and j.get("terminal_elapsed_seconds") is not None]
        lags = [k["lag"] for k in kafka if k.get("lag") is not None and lo <= k["elapsed_seconds"] < hi]
        out.append({
            "window": w, "start_minutes": round(lo / 60, 1), "jobs": len(js),
            "completed": sum(j.get("status") == "COMPLETED" for j in js),
            "not_completed": sum(j.get("accepted") and j.get("status") != "COMPLETED" for j in js),
            "conversion_n": len(convs), "conversion_median": statistics.median(convs) if convs else None,
            "conversion_p95": pct(convs, 0.95),
            "quiet_e2e_n": len(quiet), "quiet_e2e_median": statistics.median(quiet) if quiet else None,
            "quiet_e2e_p95": pct(quiet, 0.95),
            "lag_min": min(lags) if lags else None, "lag_max": max(lags) if lags else None})
    return out


def drift_ratio(windows: list[dict[str, Any]], key: str, n_key: str, min_n: int) -> dict[str, Any] | None:
    usable = [w for w in windows if w.get(key) is not None and w[n_key] >= min_n]
    if len(usable) < 2:
        return None
    first, last = usable[0][key], usable[-1][key]
    return {"first_window": usable[0]["window"], "last_window": usable[-1]["window"],
            "first": round(first, 3), "last": round(last, 3),
            "ratio": round(last / first, 3) if first else None}


def analyse(*, jobs: list[dict[str, Any]], samples: list[dict[str, Any]],
            kafka: list[dict[str, Any]], events: list[dict[str, Any]],
            bursts: list[dict[str, Any]], instability: list[dict[str, Any]],
            counters: dict[str, int], rebalance_lines: list[dict[str, Any]],
            error_lines: list[dict[str, Any]], run_seconds: float, cfg: dict[str, Any],
            interrupted: bool) -> dict[str, Any]:
    events = [dict(e, _ts=parse_ts(e.get("ts"))) for e in events]
    job_ids = {j["job_id"] for j in jobs if j.get("job_id")}
    ok_samples = [s for s in samples if "workers" in s]

    # Q1 - jobs
    accepted = [j for j in jobs if j.get("accepted")]
    completed = [j for j in accepted if j.get("status") == "COMPLETED"]
    valid = [j for j in completed if j.get("output_valid")]
    failed = [j["job_id"] for j in accepted if j.get("status") in ("FAILED", "ERROR")]
    stuck = [j["job_id"] for j in accepted if j.get("status") not in TERMINAL]
    not_found = [j["job_id"] for j in accepted if j.get("not_found")]
    upload_failures = len(jobs) - len(accepted)
    if interrupted:   # jobs still running when the user stopped the run are not "stuck"
        q1 = (bool(jobs) and upload_failures == 0 and not failed and len(valid) == len(completed))
    else:
        q1 = (bool(jobs) and upload_failures == 0 and len(completed) == len(accepted)
              and len(valid) == len(accepted))

    # Q2 - instability
    q2 = not instability

    # Q3 - drift
    conv = conversion_times(events, job_ids)
    windows = window_stats(jobs, conv, kafka, cfg["window_seconds"], run_seconds)
    d_conv = drift_ratio(windows, "conversion_median", "conversion_n", cfg["min_window_samples"])
    d_p95 = drift_ratio(windows, "conversion_p95", "conversion_n", cfg["min_window_samples"])
    d_e2e = drift_ratio(windows, "quiet_e2e_median", "quiet_e2e_n", cfg["min_window_samples"])
    ratios = [d["ratio"] for d in (d_conv, d_p95, d_e2e) if d and d["ratio"] is not None]
    q3 = None if not ratios else all(r <= cfg["drift_ratio"] for r in ratios)
    slope = None
    pairs = [(j["submitted_elapsed_seconds"] / 3600, conv[j["job_id"]]) for j in jobs if j.get("job_id") in conv]
    if len(pairs) >= 10 and len({p[0] for p in pairs}) > 1:
        slope = round(statistics.linear_regression([p[0] for p in pairs], [p[1] for p in pairs]).slope, 3)

    # Q4 / Q5 - per-burst Kafka recovery and autoscaling cycles
    cycles = []
    for i, b in enumerate(bursts):
        end = bursts[i + 1]["started_s"] if i + 1 < len(bursts) else run_seconds + 1e9
        in_cycle = [s for s in ok_samples if b["started_s"] <= s["elapsed_seconds"] < end]
        peak = max((s["workers"]["ready_replicas"] for s in in_cycle), default=0)
        peak_at = next((s["elapsed_seconds"] for s in in_cycle if s["workers"]["ready_replicas"] == peak), None)
        back = next((s["elapsed_seconds"] for s in in_cycle if peak_at is not None
                     and s["elapsed_seconds"] > peak_at and s["workers"]["ready_replicas"] == 1
                     and s["hpa"]["desired_replicas"] == 1 and not s["terminating"]), None)
        rec = next((k["elapsed_seconds"] for k in kafka if k.get("lag") is not None
                    and b["finished_s"] is not None and b["finished_s"] <= k["elapsed_seconds"] < end
                    and k["lag"] <= cfg["recover_lag"]), None)
        cycles.append({
            "burst": b["index"], "started_s": b["started_s"], "peak_ready_workers": peak,
            "scaled_up": peak >= 2, "scaled_back_to_one": back is not None,
            "scale_down_confirmed_at_s": back,
            "lag_recovery_seconds": round(rec - b["finished_s"], 1) if rec is not None else None,
            "lag_recovered": rec is not None and rec - b["finished_s"] <= cfg["recovery_timeout"]})
    lag_floor = [(w["window"], w["lag_min"]) for w in windows if w["lag_min"] is not None]
    creep = (lag_floor[-1][1] - lag_floor[0][1]) if len(lag_floor) >= 2 else None
    q4 = None if not cycles else (all(c["lag_recovered"] for c in cycles)
                                  and (creep is None or creep <= cfg["lag_creep"]))
    q5 = None if not cycles else all(c["scaled_up"] and c["scaled_back_to_one"] for c in cycles)

    # informational: rebalances not explained by a scaling change, monitoring gaps
    change_times = []
    prev = None
    for s in ok_samples:
        r = s["workers"]["ready_replicas"]
        if prev is not None and r != prev:
            change_times.append(parse_ts(s["timestamp"]))
        prev = r
    unexplained = [e for e in rebalance_lines if (t := parse_ts(e.get("ts"))) and
                   not any(c and abs((t - c).total_seconds()) <= 120 for c in change_times)]
    gaps = []
    for a, b in zip(ok_samples, ok_samples[1:]):
        if b["elapsed_seconds"] - a["elapsed_seconds"] > 3 * cfg["sample_interval"]:
            gaps.append({"from_s": a["elapsed_seconds"], "to_s": b["elapsed_seconds"]})

    questions = {"Q1_every_job_completed_with_valid_output": q1,
                 "Q2_no_unexpected_pod_restarts": q2,
                 "Q3_no_latency_drift": q3,
                 "Q4_kafka_lag_recovers_and_does_not_creep": q4,
                 "Q5_autoscaling_cycles_completed": q5}
    if any(v is False for v in questions.values()):
        result = "FAILED"
    elif any(v is None for v in questions.values()):
        result = "INCONCLUSIVE"
    else:
        result = "PASSED"
    if interrupted:
        result = "INTERRUPTED" if result != "FAILED" else "FAILED"
    return {
        "application_result": result, "questions": questions,
        "summary": {"run_minutes": round(run_seconds / 60, 1), "submitted": len(jobs),
                    "accepted": len(accepted), "upload_failures": upload_failures,
                    "completed": len(completed), "valid_outputs": len(valid),
                    "failed": failed, "stuck": stuck, "not_found": not_found,
                    "bursts": len(bursts)},
        "windows": windows,
        "drift": {"threshold_ratio": cfg["drift_ratio"], "conversion_median": d_conv,
                  "conversion_p95": d_p95, "quiet_e2e_median": d_e2e,
                  "conversion_slope_seconds_per_hour": slope},
        "burst_cycles": cycles, "lag_floor_creep": creep, "instability_events": instability,
        "informational": {
            "rebalance_lines_total": counters.get("rebalance", 0),
            "rebalance_lines_not_near_a_scaling_change": len(unexplained),
            "error_lines_total": counters.get("error", 0),
            "first_error_lines": [e["line"] for e in error_lines[:5]],
            "monitoring_gaps": gaps},
    }


# ---------------------------------------------------------------- runner
class Soak:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.api = API_URL.rstrip("/")
        self.t0 = time.monotonic()
        self.start_iso = now()
        self.lock = threading.Lock()
        self.stop_all = threading.Event()
        self.stop_load = threading.Event()
        self.samples: list[dict[str, Any]] = []
        self.kafka: list[dict[str, Any]] = []
        self.jobs: list[dict[str, Any]] = []
        self.errors: list[str] = []
        self.events: list[dict[str, Any]] = []
        self.rebalance_lines: list[dict[str, Any]] = []
        self.error_lines: list[dict[str, Any]] = []
        self.counters: dict[str, int] = {}
        self.bursts: list[dict[str, Any]] = []
        self.instability: list[dict[str, Any]] = []
        self._restarts: dict[str, int] = {}
        self._pod_uids: dict[str, str] = {}
        self._last_lag: int | None = None
        self._seq = 0
        self._seen: set[tuple[str, str]] = set()
        self._streams: dict[str, dict[str, Any]] = {}
        self._procs: list[subprocess.Popen] = []
        self.validator = concurrent.futures.ThreadPoolExecutor(max_workers=2)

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
    def _track_health(self, pods: list[dict[str, Any]]) -> None:
        seen_uids = set()
        for p in pods:
            seen_uids.add(p["uid"])
            before = self._restarts.get(p["uid"])
            restarted = False
            if before is None:
                self._restarts[p["uid"]] = p["restarts"]
            elif p["restarts"] > before:
                restarted = True
                self.instability.append({
                    "elapsed_seconds": self.elapsed(), "pod": p["name"], "group": p["group"],
                    "event": "container restarted", "restarts_before": before,
                    "restarts_after": p["restarts"], "reasons": p["last_terminated_reasons"]})
                self._restarts[p["uid"]] = p["restarts"]
            if "OOMKilled" in p["last_terminated_reasons"] and not restarted and not any(
                    i["pod"] == p["name"] and (i["event"] == "OOMKilled"
                                               or "OOMKilled" in i.get("reasons", []))
                    for i in self.instability):
                self.instability.append({"elapsed_seconds": self.elapsed(), "pod": p["name"],
                                         "group": p["group"], "event": "OOMKilled"})
            self._pod_uids[p["uid"]] = p["name"]
        for uid, name in list(self._pod_uids.items()):
            group = next((g for g in GROUPS.values() if name.startswith(
                {"workers": "ffmpeg-worker", "api": "rest-api", "kafka": "kafka"}[g])), None)
            if uid not in seen_uids and group in ("api", "kafka"):
                self.instability.append({"elapsed_seconds": self.elapsed(), "pod": name,
                                         "group": group, "event": "pod replaced or removed"})
                del self._pod_uids[uid]
                self._restarts.pop(uid, None)

    def sample(self) -> dict[str, Any]:
        item: dict[str, Any] = {"elapsed_seconds": self.elapsed()}
        try:
            pods = list_pods()
            item.update(cluster_sample(pods))
            with self.lock:
                self._track_health(pods)
        except Exception as exc:  # noqa: BLE001
            item["observation_error"] = str(exc)
        with self.lock:
            self.samples.append(item)
        return item

    def monitor_cluster(self) -> None:
        while not self.stop_all.is_set():
            self.sample()
            self.stop_all.wait(self.args.sample_interval)

    def monitor_kafka(self) -> None:
        while not self.stop_all.is_set():
            try:
                item = kafka_lag_sample(self.args.topic)
                item["elapsed_seconds"] = self.elapsed()
                with self.lock:
                    self.kafka.append(item)
                    if item["lag"] is not None:
                        self._last_lag = item["lag"]
            except Exception as exc:  # noqa: BLE001
                with self.lock:
                    self.errors.append(f"kafka monitor: {exc}")
            self.stop_all.wait(self.args.kafka_interval)

    def _ingest(self, pod: str, line: str) -> None:
        ts_token, _, msg = line.partition(" ")
        m = JOB_LINE.search(msg)
        with self.lock:
            if (pod, line) in self._seen:
                return
            self._seen.add((pod, line))
            if m:
                kind = "processing" if m.group(1).startswith("Processing") else "commit"
                self.events.append({"pod": pod, "ts": ts_token, "kind": kind, "job_id": m.group(2)})
                return
            for kind, rx, store in (("rebalance", REBALANCE_LINE, self.rebalance_lines),
                                    ("error", ERROR_LINE, self.error_lines)):
                if rx.search(msg):
                    self.counters[kind] = self.counters.get(kind, 0) + 1
                    if len(store) < KEEP_LINES:
                        store.append({"pod": pod, "ts": ts_token, "line": msg.strip()[:300]})
                    return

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

    def stream_logs(self) -> None:
        """Live log stream for every worker pod (a removed pod's logs are gone afterwards)."""
        while not self.stop_all.is_set():
            try:
                for p in list_pods():
                    if p["group"] != "workers" or p["phase"] != "Running":
                        continue
                    info = self._streams.get(p["name"])
                    dead = info is not None and not info["thread"].is_alive()
                    if info is None or (dead and not p["deletion_timestamp"]
                                        and time.monotonic() - info["started"] > 3):
                        t = threading.Thread(target=self._stream, args=(p["name"],), daemon=True)
                        with self.lock:
                            self._streams[p["name"]] = {"thread": t, "started": time.monotonic()}
                        t.start()
            except Exception as exc:  # noqa: BLE001
                with self.lock:
                    self.errors.append(f"log streamer: {exc}")
            self.stop_all.wait(5.0)

    # ---- load
    def submit_one(self, phase: str) -> None:
        videos = self.inputs()
        with self.lock:
            self._seq += 1
            seq, lag = self._seq, self._last_lag
        source = videos[(seq - 1) % len(videos)]
        record: dict[str, Any] = {
            "sequence": seq, "phase": phase, "submitted_at": now(),
            "submitted_elapsed_seconds": self.elapsed(),
            "quiet": lag is not None and lag <= self.args.quiet_lag and phase == "base"}
        try:
            with source.open("rb") as f:
                r = requests.post(f"{self.api}/upload", files={"file": (source.name, f, "video/mp4")},
                                  timeout=self.args.upload_timeout)
            record["http_status"] = r.status_code
            if r.status_code not in (200, 201, 202):
                raise RuntimeError(f"Upload HTTP {r.status_code}: {r.text[:300]}")
            body = r.json()
            job_id = body.get("job_id") or body.get("id")
            if not job_id:
                raise RuntimeError(f"Upload response has no job_id: {body}")
            record.update(accepted=True, job_id=str(job_id))
        except Exception as exc:  # noqa: BLE001
            record.update(accepted=False, error=str(exc))
            with self.lock:
                self.errors.append(f"submission {seq} ({phase}): {exc}")
        with self.lock:
            self.jobs.append(record)

    def base_load(self) -> None:
        start, i = time.monotonic(), 0
        while not self.stop_load.is_set():
            wait = start + i * self.args.base_interval - time.monotonic()
            if self.stop_load.wait(max(0.0, wait)):
                break
            self.submit_one("base")
            i += 1

    def burst_scheduler(self) -> None:
        a = self.args
        k = 0
        while True:
            at = a.warmup_minutes * 60 + k * a.burst_every_minutes * 60
            if at > a.duration_minutes * 60 - a.tail_minutes * 60:
                return
            if self.stop_load.wait(max(0.0, at - self.elapsed())):
                return
            burst = {"index": k + 1, "started_s": self.elapsed(), "finished_s": None}
            with self.lock:
                self.bursts.append(burst)
            LOG.info("Burst %d: %d jobs at %.0f s", k + 1, a.burst_jobs, burst["started_s"])
            with concurrent.futures.ThreadPoolExecutor(max_workers=a.burst_concurrency) as pool:
                list(pool.map(lambda _: self.submit_one("burst"), range(a.burst_jobs)))
            burst["finished_s"] = self.elapsed()
            k += 1

    # ---- status and outputs
    def _validate(self, job: dict[str, Any]) -> None:
        try:
            r = requests.get(f"{self.api}/get/{job['job_id']}", timeout=self.args.download_timeout)
            job["output_http_status"] = r.status_code
            job["output_bytes"] = len(r.content)
            job["output_valid"] = (r.status_code == 200 and bool(r.content)
                                   and r.content.startswith(WEBM_MAGIC))
        except Exception as exc:  # noqa: BLE001
            job["output_valid"] = False
            job["output_error"] = str(exc)

    def poll_statuses(self) -> None:
        while not self.stop_all.is_set():
            with self.lock:
                pending = [j for j in self.jobs if j.get("accepted") and j.get("status") not in TERMINAL
                           and not j.get("timed_out")]
            for job in pending:
                try:
                    r = requests.get(f"{self.api}/status/{job['job_id']}", timeout=10)
                    job["not_found"] = r.status_code == 404
                    if r.status_code == 200:
                        job["status"] = str(r.json().get("status", "UNKNOWN")).upper()
                        if job["status"] in TERMINAL:
                            job["terminal_elapsed_seconds"] = self.elapsed()
                            if job["status"] == "COMPLETED":
                                self.validator.submit(self._validate, job)
                            else:
                                job["output_valid"] = False
                except Exception as exc:  # noqa: BLE001
                    job["status_error"] = str(exc)
            self.stop_all.wait(self.args.status_interval)

    # ---- result
    def build(self, interrupted: bool, final: bool) -> dict[str, Any]:
        with self.lock:
            data = dict(jobs=[dict(j) for j in self.jobs], samples=list(self.samples),
                        kafka=list(self.kafka), events=list(self.events),
                        bursts=[dict(b) for b in self.bursts],
                        instability=list(self.instability), counters=dict(self.counters),
                        rebalance_lines=list(self.rebalance_lines),
                        error_lines=list(self.error_lines), errors=list(self.errors))
        a = self.args
        cfg = {"window_seconds": a.window_minutes * 60, "drift_ratio": a.drift_ratio,
               "min_window_samples": a.min_window_samples, "recover_lag": a.recover_lag,
               "recovery_timeout": a.burst_recovery_timeout_minutes * 60,
               "lag_creep": a.lag_creep, "sample_interval": a.sample_interval}
        analysis = analyse(jobs=data["jobs"], samples=data["samples"], kafka=data["kafka"],
                           events=data["events"], bursts=data["bursts"],
                           instability=data["instability"], counters=data["counters"],
                           rebalance_lines=data["rebalance_lines"],
                           error_lines=data["error_lines"], run_seconds=self.elapsed(),
                           cfg=cfg, interrupted=interrupted)
        result = "RUNNING" if not final else analysis["application_result"]
        return {"experiment": "soak-test", "result": result, "started_at": self.start_iso,
                "written_at": now(), "api_url": self.api, "namespace": K8S_NAMESPACE,
                "configuration": vars(a), **analysis, "samples": data["samples"],
                "kafka_samples": data["kafka"], "jobs": data["jobs"], "bursts": data["bursts"],
                "worker_log_events": data["events"], "rebalance_lines": data["rebalance_lines"],
                "error_lines": data["error_lines"], "errors": data["errors"][:200]}

    def checkpoint_loop(self, output: Path) -> None:
        while not self.stop_all.wait(self.args.checkpoint_minutes * 60):
            try:
                output.write_text(json.dumps(self.build(False, False), indent=1, default=str) + "\n")
            except Exception as exc:  # noqa: BLE001
                LOG.warning("checkpoint failed: %s", exc)

    def wait_settled(self) -> None:
        """After load stops: every job terminal, then back to one worker."""
        deadline = time.monotonic() + self.args.job_timeout
        while time.monotonic() < deadline:
            with self.lock:
                pending = [j for j in self.jobs if j.get("accepted") and j.get("status") not in TERMINAL]
            if not pending:
                break
            time.sleep(2.0)
        else:
            with self.lock:
                for j in self.jobs:
                    if j.get("accepted") and j.get("status") not in TERMINAL:
                        j["timed_out"] = True
        deadline = time.monotonic() + self.args.final_scale_down_timeout
        while time.monotonic() < deadline:
            with self.lock:
                s = next((x for x in reversed(self.samples) if "workers" in x), None)
            if s and s["workers"]["ready_replicas"] == 1 and s["hpa"]["desired_replicas"] == 1 \
                    and not s["terminating"]:
                return
            time.sleep(2.0)

    def run(self, output: Path) -> dict[str, Any]:
        base = self.sample()
        if "workers" not in base or base["workers"]["ready_replicas"] != 1:
            raise RuntimeError(f"Expected exactly 1 ready worker at start; sample: {base}")
        LOG.info("Soak run of %.0f minutes starting", self.args.duration_minutes)
        threads = [threading.Thread(target=t, daemon=True) for t in
                   (self.monitor_cluster, self.monitor_kafka, self.stream_logs, self.poll_statuses)]
        threads.append(threading.Thread(target=self.checkpoint_loop, args=(output,), daemon=True))
        for t in threads:
            t.start()
        load = [threading.Thread(target=self.base_load, daemon=True),
                threading.Thread(target=self.burst_scheduler, daemon=True)]
        interrupted = False
        try:
            for t in load:
                t.start()
            end = time.monotonic() + self.args.duration_minutes * 60
            while time.monotonic() < end:
                time.sleep(1.0)
                if int(self.elapsed()) % 600 == 0:
                    LOG.info("t=%.0f min, jobs submitted: %d", self.elapsed() / 60, len(self.jobs))
            self.stop_load.set()
            for t in load:
                t.join(timeout=self.args.upload_timeout + 30)
            self.wait_settled()
        except KeyboardInterrupt:
            interrupted = True
            LOG.warning("Interrupted; building a result from the data collected so far")
        finally:
            self.stop_load.set()
            self.validator.shutdown(wait=True)
            self.sample()
            self.stop_all.set()
            for t in threads:
                t.join(timeout=10)
            for proc in self._procs:
                proc.terminate()
        return self.build(interrupted, True)


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--duration-minutes", type=float, default=240.0)
    p.add_argument("--warmup-minutes", type=float, default=5.0, help="base load only, before the first burst")
    p.add_argument("--base-interval", type=float, default=12.0, help="seconds between base-load jobs")
    p.add_argument("--burst-jobs", type=int, default=20)
    p.add_argument("--burst-every-minutes", type=float, default=30.0)
    p.add_argument("--burst-concurrency", type=int, default=4)
    p.add_argument("--tail-minutes", type=float, default=20.0, help="no new burst this close to the end")
    p.add_argument("--window-minutes", type=float, default=30.0, help="drift comparison window")
    p.add_argument("--sample-interval", type=float, default=30.0)
    p.add_argument("--kafka-interval", type=float, default=30.0)
    p.add_argument("--status-interval", type=float, default=5.0)
    p.add_argument("--checkpoint-minutes", type=float, default=10.0)
    p.add_argument("--job-timeout", type=float, default=1800.0)
    p.add_argument("--final-scale-down-timeout", type=float, default=1200.0)
    p.add_argument("--upload-timeout", type=float, default=120.0)
    p.add_argument("--download-timeout", type=float, default=120.0)
    p.add_argument("--topic", default="video-jobs")
    p.add_argument("--lag-threshold", type=int, default=2, help="KEDA lagThreshold")
    p.add_argument("--quiet-lag", type=int, default=4, help="base jobs submitted at or below this lag count as quiet")
    p.add_argument("--recover-lag", type=int, default=4, help="lag at or below this = recovered after a burst")
    p.add_argument("--burst-recovery-timeout-minutes", type=float, default=20.0)
    p.add_argument("--drift-ratio", type=float, default=1.3, help="max last/first window ratio")
    p.add_argument("--lag-creep", type=int, default=2, help="max increase of the per-window minimum lag")
    p.add_argument("--min-window-samples", type=int, default=5)
    p.add_argument("--output", type=Path)
    a = p.parse_args()
    if a.duration_minutes <= a.warmup_minutes or a.base_interval <= 0 or a.burst_jobs < 1:
        p.error("need duration > warmup, base-interval > 0 and burst-jobs >= 1")
    return a


def main() -> int:
    args = parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    output_dir = Path(RESULTS_DIR) / "soak-test"
    output_dir.mkdir(parents=True, exist_ok=True)
    output = args.output or output_dir / (
        f"soak-test-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:8]}.json")
    soak = Soak(args)
    try:
        result = soak.run(output)
    except Exception as exc:  # noqa: BLE001
        LOG.exception("Experiment aborted")
        result = {"experiment": "soak-test", "result": "ERROR", "error": repr(exc),
                  "jobs": soak.jobs, "samples": soak.samples, "errors": soak.errors}
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(result, indent=1, default=str) + "\n")
    brief_windows = [{k: w.get(k) for k in ("window", "start_minutes", "jobs", "not_completed",
                                            "conversion_median", "quiet_e2e_median", "lag_min", "lag_max")}
                     for w in result.get("windows", [])]
    print(json.dumps({**{k: result.get(k) for k in (
        "experiment", "result", "questions", "summary", "drift", "burst_cycles",
        "lag_floor_creep", "instability_events", "informational", "error")},
        "windows": brief_windows}, indent=2, default=str))
    print(f"\nResult written to: {output}")
    return {"PASSED": 0, "FAILED": 1, "INCONCLUSIVE": 2, "INTERRUPTED": 4}.get(result["result"], 3)


if __name__ == "__main__":
    raise SystemExit(main())
