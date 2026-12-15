#!/usr/bin/env python3
"""Extended soak test driven by k6: steady base load plus periodic bursts.

Run from the repository root:
  python -m tests.chaos.runner.run_soak_test_k6                      # 4 hours
  python -m tests.chaos.runner.run_soak_test_k6 --duration-minutes 30 --warmup-minutes 3 \
      --burst-every-minutes 10 --tail-minutes 12 --window-minutes 10   # validation run

The runner starts `k6 run loadtest/soak-bursts.js` (your upload-helper.js does the
uploads and status polling) and, while k6 runs, observes the cluster the same way as
run_soak_test.py: pods and restarts, replicas, Kafka lag, worker logs.

Questions answered:
  Q1 k6 reported no failed or timed-out jobs and no breached thresholds, and the sampled
     outputs (every --sample-every-th completed job, taken from worker logs) are valid WebM
  Q2 no unexpected pod restarts or OOM kills (workers, REST API, Kafka)
  Q3 no conversion-time drift (median and p95 of the last window vs the first window)
  Q4 Kafka lag recovered after every burst and the baseline lag did not creep upwards
  Q5 every burst scaled workers up and back to one worker

Differences from run_soak_test.py: job ids and timings come from worker logs, not from
the load generator, so there is no quiet-time end-to-end latency; k6's own completion
time (avg/p95/max) is reported from its summary. After a burst, lag recovery is measured
from the moment lag peaked. Ctrl+C stops k6 gracefully and still writes a result.
"""
from __future__ import annotations

import argparse
import json
import logging
import shutil
import signal
import subprocess
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from tests.config import API_URL, K8S_NAMESPACE, RESULTS_DIR
from tests.chaos.runner.run_soak_test import analyse, now, parse_ts, Soak

LOG = logging.getLogger("soak-test-k6")


def read_k6_summary(path: Path) -> dict[str, Any]:
    """Pull the numbers we need from `k6 --summary-export` (missing counters mean 0)."""
    if not path.exists():
        return {"available": False}
    try:
        metrics = json.loads(path.read_text()).get("metrics", {})
    except (OSError, ValueError) as exc:
        return {"available": False, "error": str(exc)}

    def count(name: str) -> int:
        return int(metrics.get(name, {}).get("count", 0) or 0)

    def trend(name: str) -> dict[str, Any] | None:
        m = metrics.get(name)
        return None if not m else {k: (round(m[k], 1) if isinstance(m.get(k), (int, float)) else None)
                                   for k in ("avg", "med", "p(90)", "p(95)", "max")}

    thresholds = {f"{name}: {expr}": value
                  for name, m in metrics.items() for expr, value in (m.get("thresholds") or {}).items()}
    checks = metrics.get("checks", {})
    http_failed = metrics.get("http_req_failed", {})
    return {"available": True, "jobs_completed": count("jobs_completed"),
            "jobs_timed_out": count("jobs_timed_out"), "jobs_failed": count("jobs_failed"),
            "checks_passed": int(checks.get("passes", 0) or 0),
            "checks_failed": int(checks.get("fails", 0) or 0),
            "http_requests_failed": int(http_failed.get("passes", 0) or 0),
            "job_completion_time_ms": trend("job_completion_time"),
            "job_end_to_end_time_ms": trend("job_end_to_end_time"),
            "video_upload_duration_ms": trend("video_upload_duration"),
            "thresholds_raw": thresholds}


class K6Soak(Soak):
    def __init__(self, args: argparse.Namespace):
        super().__init__(args)
        self.k6_proc: subprocess.Popen | None = None
        self.k6_started_s: float | None = None
        self.k6_finished_s: float | None = None
        self.k6_exit: int | None = None
        self.output_checks: dict[str, dict[str, Any]] = {}
        self.k6_dir: Path | None = None
        self.start_dt = parse_ts(self.start_iso)

    # ---- k6
    def k6_command(self, summary: Path) -> list[str]:
        a = self.args
        env = {"BASE_URL": self.api, "VUS": a.vus, "DURATION_MIN": a.duration_minutes,
               "WARMUP_MIN": a.warmup_minutes, "BURST_EVERY_MIN": a.burst_every_minutes,
               "BURST_JOBS": a.burst_jobs, "BURST_VUS": a.burst_vus, "TAIL_MIN": a.tail_minutes}
        cmd = [a.k6_bin, "run", "--quiet", "--no-color", "--summary-export", str(summary)]
        for k, v in env.items():
            cmd += ["-e", f"{k}={v:g}" if isinstance(v, float) else f"{k}={v}"]
        for item in a.k6_env:
            cmd += ["-e", item]
        return cmd + [str(a.k6_script)]

    def launch_k6(self, summary: Path, log_path: Path) -> None:
        cmd = self.k6_command(summary)
        LOG.info("Starting k6: %s", " ".join(cmd))
        self.k6_log = log_path.open("w")
        self.k6_started_s = self.elapsed()
        self.k6_proc = subprocess.Popen(cmd, stdout=self.k6_log, stderr=subprocess.STDOUT, text=True)

    def wait_k6(self, interrupted: bool) -> None:
        if self.k6_proc is None:
            return
        try:
            if interrupted and self.k6_proc.poll() is None:
                self.k6_proc.send_signal(signal.SIGINT)
            self.k6_proc.wait(timeout=240 if interrupted else None)
        except subprocess.TimeoutExpired:
            self.k6_proc.terminate()
            self.k6_proc.wait(timeout=30)
        self.k6_exit = self.k6_proc.returncode
        self.k6_finished_s = self.elapsed()
        self.k6_log.close()

    # ---- output sampling by job ids found in worker logs
    def committed_ids(self) -> list[str]:
        """Distinct committed job ids in order of first commit."""
        with self.lock:
            commits = [e for e in self.events if e["kind"] == "commit"]
        seen, out = set(), []
        for e in sorted(commits, key=lambda e: parse_ts(e["ts"]) or datetime.min.replace(tzinfo=timezone.utc)):
            if e["job_id"] not in seen:
                seen.add(e["job_id"])
                out.append(e["job_id"])
        return out

    def sample_outputs(self) -> None:
        taken: set[str] = set()
        while not self.stop_all.is_set():
            for n, job_id in enumerate(self.committed_ids(), start=1):
                if n % self.args.sample_every == 0 and job_id not in taken:
                    taken.add(job_id)
                    record: dict[str, Any] = {"job_id": job_id}
                    with self.lock:
                        self.output_checks[job_id] = record
                    self.validator.submit(self._validate, record)
            self.stop_all.wait(5.0)

    # ---- result
    def synthetic_jobs(self, events: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """One record per job id seen in worker logs: first start and first commit."""
        first_start: dict[str, datetime] = {}
        first_commit: dict[str, datetime] = {}
        for e in events:
            t = parse_ts(e.get("ts"))
            if t is None:
                continue
            target = first_start if e["kind"] == "processing" else first_commit
            if e["job_id"] not in target or t < target[e["job_id"]]:
                target[e["job_id"]] = t
        jobs = []
        for job_id in sorted(set(first_start) | set(first_commit), key=lambda j: first_start.get(j) or first_commit[j]):
            t0 = first_start.get(job_id) or first_commit[job_id]
            rec: dict[str, Any] = {
                "job_id": job_id, "accepted": True,
                "submitted_elapsed_seconds": (t0 - self.start_dt).total_seconds(), "quiet": False,
                "status": "COMPLETED" if job_id in first_commit else "PROCESSING"}
            if job_id in first_commit:
                rec["terminal_elapsed_seconds"] = (first_commit[job_id] - self.start_dt).total_seconds()
            jobs.append(rec)
        return jobs

    def burst_records(self, kafka: list[dict[str, Any]], run_seconds: float) -> list[dict[str, Any]]:
        a = self.args
        if self.k6_started_s is None:
            return []
        out, k = [], 0
        while True:
            at = a.warmup_minutes * 60 + k * a.burst_every_minutes * 60
            if at > a.duration_minutes * 60 - a.tail_minutes * 60:
                break
            start = self.k6_started_s + at
            if start > run_seconds:
                break
            window = [s for s in kafka if s.get("lag") is not None and start <= s["elapsed_seconds"] <= start + 600]
            peak = max(window, key=lambda s: (s["lag"], -s["elapsed_seconds"]), default=None)
            out.append({"index": k + 1, "started_s": start,
                        "finished_s": peak["elapsed_seconds"] if peak else start,
                        "peak_lag": peak["lag"] if peak else None})
            k += 1
        return out

    def build(self, interrupted: bool, final: bool) -> dict[str, Any]:
        with self.lock:
            data = dict(samples=list(self.samples), kafka=list(self.kafka), events=list(self.events),
                        instability=list(self.instability), counters=dict(self.counters),
                        rebalance_lines=list(self.rebalance_lines), error_lines=list(self.error_lines),
                        errors=list(self.errors), checks=[dict(v) for v in self.output_checks.values()])
        a = self.args
        events = [dict(e) for e in data["events"]]
        jobs = self.synthetic_jobs(events)
        bursts = self.burst_records(data["kafka"], self.elapsed())
        cfg = {"window_seconds": a.window_minutes * 60, "drift_ratio": a.drift_ratio,
               "min_window_samples": a.min_window_samples, "recover_lag": a.recover_lag,
               "recovery_timeout": a.burst_recovery_timeout_minutes * 60,
               "lag_creep": a.lag_creep, "sample_interval": a.sample_interval}
        analysis = analyse(jobs=jobs, samples=data["samples"], kafka=data["kafka"], events=events,
                           bursts=bursts, instability=data["instability"], counters=data["counters"],
                           rebalance_lines=data["rebalance_lines"], error_lines=data["error_lines"],
                           run_seconds=self.elapsed(), cfg=cfg, interrupted=interrupted)

        # Q1 comes from k6 + sampled outputs, not from analyse() (which has no upload data)
        summary = read_k6_summary(self.summary_path) if final and self.summary_path else {"available": False}
        checked = [c for c in data["checks"] if "output_valid" in c]
        invalid = [c["job_id"] for c in checked if not c["output_valid"]]
        committed = {e["job_id"] for e in events if e["kind"] == "commit"}
        started_only = [j["job_id"] for j in jobs if j["status"] != "COMPLETED"]
        k6_reasons = []
        if final:
            if not summary["available"]:
                k6_reasons.append("no k6 summary was written")
            else:
                for key in ("jobs_timed_out", "jobs_failed", "checks_failed"):
                    if summary[key]:
                        k6_reasons.append(f"{key}={summary[key]}")
            if self.k6_exit not in (0, None) and not interrupted:
                k6_reasons.append("k6 exit code 99: a k6 threshold was breached"
                                  if self.k6_exit == 99 else f"k6 exited with code {self.k6_exit}")
            if invalid:
                k6_reasons.append(f"{len(invalid)} sampled outputs invalid")
            if started_only and not interrupted:
                k6_reasons.append(f"{len(started_only)} jobs started but never committed")
        if not final:
            q1: bool | None = None
        elif k6_reasons:
            q1 = False
        elif not checked and not interrupted:
            q1 = None        # k6 clean but no output could be sampled
        else:
            q1 = True
        analysis["questions"]["Q1_k6_jobs_succeeded_and_sampled_outputs_valid"] = q1
        analysis["questions"].pop("Q1_every_job_completed_with_valid_output", None)
        questions = analysis["questions"]
        if any(v is False for v in questions.values()):
            result = "FAILED"
        elif any(v is None for v in questions.values()):
            result = "INCONCLUSIVE"
        else:
            result = "PASSED"
        if interrupted and result != "FAILED":
            result = "INTERRUPTED"
        analysis["application_result"] = result

        k6_done = summary.get("jobs_completed")
        analysis["summary"] = {
            "run_minutes": analysis["summary"]["run_minutes"], "bursts": len(bursts),
            "k6_jobs_completed": k6_done, "k6_jobs_timed_out": summary.get("jobs_timed_out"),
            "k6_jobs_failed": summary.get("jobs_failed"), "k6_exit_code": self.k6_exit,
            "distinct_jobs_committed_in_worker_logs": len(committed),
            "k6_vs_worker_logs": (None if k6_done is None else
                                  ("MATCH" if len(committed) >= k6_done else "WORKER_LOGS_MISSING_JOBS")),
            "q1_reasons": k6_reasons,
            "output_samples": {"every_nth_job": a.sample_every, "checked": len(checked),
                               "invalid": invalid}}
        analysis["k6"] = summary
        return {"experiment": "soak-test-k6", "result": result if final else "RUNNING",
                "started_at": self.start_iso, "written_at": now(), "api_url": self.api,
                "namespace": K8S_NAMESPACE, "configuration": {k: str(v) for k, v in vars(a).items()},
                **analysis, "samples": data["samples"], "kafka_samples": data["kafka"],
                "bursts": bursts, "output_checks": data["checks"], "jobs": jobs,
                "worker_log_events": events, "rebalance_lines": data["rebalance_lines"],
                "error_lines": data["error_lines"], "errors": data["errors"][:200]}

    def settle(self) -> None:
        """After k6 ends: back to one worker."""
        deadline = time.monotonic() + self.args.final_scale_down_timeout
        while time.monotonic() < deadline:
            with self.lock:
                s = next((x for x in reversed(self.samples) if "workers" in x), None)
            if s and s["workers"]["ready_replicas"] == 1 and s["hpa"]["desired_replicas"] == 1 \
                    and not s["terminating"]:
                return
            time.sleep(2.0)

    def drain_logs(self, timeout: float = 90.0) -> None:
        """k6 can finish while the last conversions are still running: wait for their commit lines."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with self.lock:
                started = {e["job_id"] for e in self.events if e["kind"] == "processing"}
                committed = {e["job_id"] for e in self.events if e["kind"] == "commit"}
            if started <= committed:
                return
            time.sleep(1.0)

    def run_k6(self, output: Path) -> dict[str, Any]:
        first = self.sample()
        if "workers" not in first or first["workers"]["ready_replicas"] != 1:
            raise RuntimeError(f"Expected exactly 1 ready worker at start; sample: {first}")
        run_dir = output.with_suffix("")
        run_dir.mkdir(parents=True, exist_ok=True)
        self.summary_path = run_dir / "k6-summary.json"
        threads = [threading.Thread(target=t, daemon=True) for t in
                   (self.monitor_cluster, self.monitor_kafka, self.stream_logs, self.sample_outputs)]
        threads.append(threading.Thread(target=self.checkpoint_loop, args=(output,), daemon=True))
        for t in threads:
            t.start()
        interrupted = False
        try:
            self.launch_k6(self.summary_path, run_dir / "k6.log")
            last = 0
            while self.k6_proc.poll() is None:
                time.sleep(1.0)
                minute = int(self.elapsed() // 600)
                if minute > last:
                    last = minute
                    LOG.info("t=%.0f min, jobs committed so far: %d", self.elapsed() / 60,
                             len(self.committed_ids()))
            self.wait_k6(False)
            if self.k6_exit not in (0, 99):
                LOG.error("k6 exited with code %s - see %s", self.k6_exit, run_dir / "k6.log")
            self.drain_logs()
            self.settle()
        except KeyboardInterrupt:
            interrupted = True
            LOG.warning("Interrupted; stopping k6 and building a result from the data so far")
            self.wait_k6(True)
        finally:
            self.validator.shutdown(wait=True)
            self.sample()
            self.stop_all.set()
            for t in threads:
                t.join(timeout=10)
            for proc in self._procs:
                proc.terminate()
        return self.build(interrupted, True)


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--k6-bin", default="k6")
    p.add_argument("--k6-script", type=Path, default=Path("loadtest/soak-bursts.js"))
    p.add_argument("--k6-env", action="append", default=[], metavar="KEY=VALUE",
                   help="extra -e KEY=VALUE for k6 (e.g. VIDEO_PATH=...); repeatable")
    p.add_argument("--duration-minutes", type=float, default=240.0)
    p.add_argument("--warmup-minutes", type=float, default=5.0)
    p.add_argument("--vus", type=int, default=2, help="base-load VUs (about one busy worker)")
    p.add_argument("--burst-every-minutes", type=float, default=30.0)
    p.add_argument("--burst-jobs", type=int, default=20)
    p.add_argument("--burst-vus", type=int, default=6)
    p.add_argument("--tail-minutes", type=float, default=20.0)
    p.add_argument("--sample-every", type=int, default=10, help="validate every Nth completed job's output")
    p.add_argument("--window-minutes", type=float, default=30.0)
    p.add_argument("--sample-interval", type=float, default=30.0)
    p.add_argument("--kafka-interval", type=float, default=30.0)
    p.add_argument("--checkpoint-minutes", type=float, default=10.0)
    p.add_argument("--final-scale-down-timeout", type=float, default=1200.0)
    p.add_argument("--download-timeout", type=float, default=120.0)
    p.add_argument("--topic", default="video-jobs")
    p.add_argument("--recover-lag", type=int, default=4)
    p.add_argument("--burst-recovery-timeout-minutes", type=float, default=20.0)
    p.add_argument("--drift-ratio", type=float, default=1.3)
    p.add_argument("--lag-creep", type=int, default=2)
    p.add_argument("--min-window-samples", type=int, default=5)
    p.add_argument("--output", type=Path)
    a = p.parse_args()
    if a.duration_minutes <= a.warmup_minutes or a.sample_every < 1 or a.burst_jobs < 1:
        p.error("need duration > warmup, sample-every >= 1 and burst-jobs >= 1")
    if shutil.which(a.k6_bin) is None:
        p.error(f"k6 binary not found: {a.k6_bin}")
    if not a.k6_script.exists():
        p.error(f"k6 script not found: {a.k6_script} (run from the repository root)")
    return a


def main() -> int:
    args = parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    output_dir = Path(RESULTS_DIR) / "soak-test"
    output_dir.mkdir(parents=True, exist_ok=True)
    output = args.output or output_dir / (
        f"soak-test-k6-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:8]}.json")
    soak = K6Soak(args)
    try:
        result = soak.run_k6(output)
    except Exception as exc:  # noqa: BLE001
        LOG.exception("Experiment aborted")
        if soak.k6_proc and soak.k6_proc.poll() is None:
            soak.k6_proc.terminate()
        result = {"experiment": "soak-test-k6", "result": "ERROR", "error": repr(exc),
                  "samples": soak.samples, "errors": soak.errors}
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(result, indent=1, default=str) + "\n")
    brief = [{k: w.get(k) for k in ("window", "start_minutes", "jobs", "not_completed",
                                    "conversion_median", "lag_min", "lag_max")}
             for w in result.get("windows", [])]
    print(json.dumps({**{k: result.get(k) for k in (
        "experiment", "result", "questions", "summary", "k6", "drift", "burst_cycles",
        "lag_floor_creep", "instability_events", "informational", "error")}, "windows": brief},
        indent=2, default=str))
    print(f"\nResult written to: {output}")
    return {"PASSED": 0, "FAILED": 1, "INCONCLUSIVE": 2, "INTERRUPTED": 4}.get(result["result"], 3)


if __name__ == "__main__":
    raise SystemExit(main())