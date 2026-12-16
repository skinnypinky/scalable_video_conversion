#!/usr/bin/env python3
"""Kill an ffmpeg worker during active conversion while submitting video jobs.

Run from repository root:
  python tests/chaos/runner/run_worker_failure_under_load.py
"""
from __future__ import annotations
import argparse
import concurrent.futures
import json
import os
import re
import subprocess
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests
from tests.config import API_URL, CHAOS_NAMESPACE, K8S_NAMESPACE, RESULTS_DIR, VIDEO_DIR

TOTAL_JOBS = 20
JOBS_BEFORE_FAILURE = 3
UPLOAD_INTERVAL = 2.0
STATUS_POLL_INTERVAL = 0.2
JOB_TIMEOUT = 600
WORKER_RECOVERY_TIMEOUT = 180
KAFKA_MONITOR_INTERVAL = 8.0
HTTP_TIMEOUT = 15
BROKER_CLI_POD = os.getenv("BROKER_CLI_POD", "kafka-broker-0")
KAFKA_GROUP = "ffmpeg-workers"
WORKER_LABEL = "app=ffmpeg-worker"
CHAOS_NAME = "worker-failure-under-load"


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


def pod_info(pod: dict[str, Any]) -> dict[str, Any]:
    md, st = pod.get("metadata", {}), pod.get("status", {})
    ready = any(c.get("type") == "Ready" and c.get("status") == "True"
                for c in st.get("conditions", []))
    return {"name": md.get("name"), "uid": md.get("uid"),
            "phase": st.get("phase"), "ready": ready,
            "node": pod.get("spec", {}).get("nodeName"),
            "created_at": md.get("creationTimestamp")}


def worker_pods() -> list[dict[str, Any]]:
    data = kubectl_json(["get", "pods", "-n", K8S_NAMESPACE,
                         "-l", WORKER_LABEL, "-o", "json"])
    return data.get("items", [])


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


def upload(video: Path, sequence: int) -> dict[str, Any]:
    started = time.monotonic()
    record = {"sequence": sequence, "submitted_at": now()}
    try:
        with video.open("rb") as f:
            r = requests.post(
                f"{API_URL.rstrip('/')}/upload",
                files={"file": (video.name, f, "video/mp4")},
                timeout=HTTP_TIMEOUT,
            )
        record["upload_latency_seconds"] = round(time.monotonic() - started, 3)
        try:
            body = r.json()
        except ValueError:
            body = {}
        record["http_status"] = r.status_code
        if r.status_code == 202 and body.get("job_id"):
            record.update(accepted=True, job_id=str(body["job_id"]),
                          status=body.get("status", "PENDING"))
        else:
            record.update(accepted=False, error=str(body.get("detail", r.text[:300])))
    except Exception as exc:
        record.update(accepted=False, error=repr(exc),
                      upload_latency_seconds=round(time.monotonic() - started, 3))
    return record


def get_status(job_id: str) -> tuple[str, dict[str, Any] | None, str | None]:
    try:
        r = requests.get(f"{API_URL.rstrip('/')}/status/{job_id}", timeout=HTTP_TIMEOUT)
        if r.status_code == 200:
            return job_id, r.json(), None
        return job_id, None, f"HTTP {r.status_code}: {r.text[:150]}"
    except Exception as exc:
        return job_id, None, repr(exc)


def processing_pod(job_id: str) -> dict[str, Any] | None:
    for pod in worker_pods():
        info = pod_info(pod)
        if info["phase"] != "Running":
            continue
        logs = run(["kubectl", "logs", "-n", K8S_NAMESPACE, info["name"],
                    "--all-containers=true", "--prefix=true", "--since=3m"],
                   timeout=20, check=False)
        combined = logs.stdout + "\n" + logs.stderr
        matching = [line.strip() for line in combined.splitlines()
                    if job_id in line and ("Processing job" in line or
                                           "Converting" in line or
                                           "COMPLETED and committed job" in line)]
        if any(re.search(rf"Processing job:\s*{re.escape(job_id)}\b", line)
               for line in matching):
            info["job_log_matches"] = matching[:10]
            return info
    return None


def collect_job_log_evidence(job_id: str) -> list[dict[str, Any]]:
    """Return timestamped worker-log lines mentioning the target job."""
    evidence = []
    try:
        pods = worker_pods()
    except Exception:
        return evidence
    for pod in pods:
        info = pod_info(pod)
        if info["phase"] not in ("Running", "Pending"):
            continue
        logs = run(["kubectl", "logs", "-n", K8S_NAMESPACE, info["name"],
                    "--all-containers=true", "--prefix=true", "--timestamps=true",
                    "--since=15m"], timeout=20, check=False)
        combined = logs.stdout + "\n" + logs.stderr
        matching = [line.strip() for line in combined.splitlines()
                    if job_id in line and ("Processing job" in line or
                                           "Converting" in line or
                                           "COMPLETED and committed job" in line)]
        if matching:
            lines = []
            for line in matching[:20]:
                match = re.search(r"(\d{4}-\d{2}-\d{2}T[^ ]+)", line)
                log_timestamp = match.group(1) if match else None
                lines.append({"line": line, "log_timestamp": log_timestamp})
            evidence.append({"observed_at": now(), "pod": info, "lines": lines})
    return evidence



def wait_processing(jobs: dict[str, dict[str, Any]], lock: threading.Lock,
                    stop: threading.Event, timeout: int = 180):
    """Find a job currently PROCESSING and match it to a worker log."""
    deadline = time.monotonic() + timeout
    with concurrent.futures.ThreadPoolExecutor(max_workers=12) as pool:
        while time.monotonic() < deadline and not stop.is_set():
            with lock:
                ids = list(jobs)
            futures = [pool.submit(get_status, jid) for jid in ids]
            for future in concurrent.futures.as_completed(futures):
                jid, payload, error = future.result()
                if payload is None:
                    continue
                status = payload.get("status", "UNKNOWN")
                updated = payload.get("updated_at")
                with lock:
                    state = jobs.get(jid)
                    if state is None:
                        continue
                    if (status != state.get("latest_status")
                            or updated != state.get("latest_updated_at")):
                        state.setdefault("transitions", []).append({
                            "observed_at": now(),
                            "status": status,
                            "status_updated_at": updated,
                            "conversion_failures": payload.get("conversion_failures"),
                            "source": "pre-chaos-refresh",
                        })
                    state["latest_status"] = status
                    state["latest_updated_at"] = updated
            with lock:
                candidates = [jid for jid, state in jobs.items()
                              if state.get("latest_status") == "PROCESSING"]
            for jid in candidates:
                pod = processing_pod(jid)
                if pod:
                    return jid, pod
            time.sleep(0.25)
    return None


def apply_pod_chaos(target_pod: str) -> None:
    # Explicit pod selector ensures we kill the pod whose log showed the target job.
    manifest = {
        "apiVersion": "chaos-mesh.org/v1alpha1",
        "kind": "PodChaos",
        "metadata": {"name": CHAOS_NAME, "namespace": CHAOS_NAMESPACE},
        "spec": {
            "action": "pod-kill", "mode": "one",
            "selector": {
                "namespaces": [K8S_NAMESPACE],
                "pods": {K8S_NAMESPACE: [target_pod]},
            },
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


def wait_chaos(key: str, timeout: int):
    deadline = time.monotonic() + timeout
    state = {}
    while time.monotonic() < deadline:
        state = chaos_state()
        if state.get(key):
            return True, state
        time.sleep(0.5)
    return False, state


def kafka_group_sample() -> dict[str, Any]:
    p = run([
        "kubectl", "exec", "-n", K8S_NAMESPACE, BROKER_CLI_POD, "-c", "kafka", "--",
        "/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "kafka:9092",
        "--describe", "--group", KAFKA_GROUP,
    ], timeout=25, check=False)
    return {"timestamp": now(), "returncode": p.returncode,
            "output": p.stdout.strip()[:4000], "error": p.stderr.strip()[:300]}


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
    except Exception as exc:
        return {"valid": False, "error": repr(exc)}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--video")
    ap.add_argument("--jobs", type=int, default=TOTAL_JOBS)
    ap.add_argument("--before-failure", type=int, default=JOBS_BEFORE_FAILURE)
    ap.add_argument("--upload-interval", type=float, default=UPLOAD_INTERVAL)
    ap.add_argument("--job-timeout", type=int, default=JOB_TIMEOUT)
    ap.add_argument("--worker-timeout", type=int, default=WORKER_RECOVERY_TIMEOUT)
    ap.add_argument("--job-log-poll-interval", type=float, default=1.0,
                    help="Seconds between target-job worker log snapshots")
    args = ap.parse_args()
    if args.jobs < 2 or not 1 <= args.before_failure < args.jobs:
        ap.error("--jobs must be >= 2 and --before-failure between 1 and jobs-1")

    video = choose_video(args.video)
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
    outdir = Path(RESULTS_DIR) / f"worker-failure-under-load-{run_id}"
    outdir.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()

    result: dict[str, Any] = {
        "experiment": "worker-failure-under-load", "run_id": run_id,
        "started_at": now(), "api_url": API_URL, "video": str(video),
        "configuration": {
            "total_jobs": args.jobs, "jobs_before_failure": args.before_failure,
            "upload_interval_seconds": args.upload_interval,
            "status_poll_interval_seconds": STATUS_POLL_INTERVAL,
            "job_timeout_seconds": args.job_timeout,
            "worker_recovery_timeout_seconds": args.worker_timeout,
            "job_log_poll_interval_seconds": args.job_log_poll_interval,
            "kafka_group": KAFKA_GROUP,
        },
        "baseline_workers": [], "uploads": [], "job_observations": {},
        "worker_events": [], "kafka_group_observations": [],
        "job_log_evidence": [], "chaos": {},
        "result": "NOT_RUN",
    }
    stop = threading.Event()
    lock = threading.Lock()
    jobs: dict[str, dict[str, Any]] = {}
    monitor_errors: list[str] = []
    monitor_thread = None
    kafka_thread = None
    job_log_thread = None
    target_info = None
    replacement_ready = False
    chaos_recovered = False
    chaos_apply_attempted = False

    try:
        baseline = [pod_info(p) for p in worker_pods()]
        result["baseline_workers"] = baseline
        if not any(p["ready"] for p in baseline):
            raise RuntimeError("No Ready ffmpeg-worker pod at experiment start.")
        if chaos_state().get("exists"):
            raise RuntimeError(f"PodChaos {CHAOS_NAME} already exists; inspect it first.")

        def status_worker_monitor():
            """Poll job statuses and worker pod changes independently of Kafka."""
            last_pods = None
            max_workers = min(20, max(4, args.jobs))
            with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as pool:
                while not stop.is_set():
                    with lock:
                        ids = list(jobs)
                    futures = [pool.submit(get_status, jid) for jid in ids]
                    for future in concurrent.futures.as_completed(futures):
                        if stop.is_set():
                            break
                        jid, payload, error = future.result()
                        if payload is None:
                            if error and len(monitor_errors) < 100:
                                monitor_errors.append(f"{jid}: {error}")
                            continue
                        status = payload.get("status", "UNKNOWN")
                        updated = payload.get("updated_at")
                        with lock:
                            state = jobs.get(jid)
                            if state is None:
                                continue
                            if (status != state.get("latest_status")
                                    or updated != state.get("latest_updated_at")):
                                state.setdefault("transitions", []).append({
                                    "observed_at": now(),
                                    "status": status,
                                    "status_updated_at": updated,
                                    "conversion_failures": payload.get("conversion_failures"),
                                })
                            state["latest_status"] = status
                            state["latest_updated_at"] = updated
                    try:
                        pods = [pod_info(p) for p in worker_pods()]
                        signature = tuple(sorted(
                            (p["name"], p["uid"], p["phase"], p["ready"])
                            for p in pods
                        ))
                        if signature != last_pods:
                            result["worker_events"].append({
                                "observed_at": now(), "pods": pods
                            })
                            last_pods = signature
                    except Exception as exc:
                        if len(monitor_errors) < 100:
                            monitor_errors.append(f"worker monitor: {exc!r}")
                    stop.wait(STATUS_POLL_INTERVAL)

        def kafka_monitor():
            """Slow Kafka consumer-group snapshots run in their own thread."""
            while not stop.is_set():
                try:
                    result["kafka_group_observations"].append(kafka_group_sample())
                except Exception as exc:
                    if len(monitor_errors) < 100:
                        monitor_errors.append(f"Kafka monitor: {exc!r}")
                stop.wait(KAFKA_MONITOR_INTERVAL)

        monitor_thread = threading.Thread(
            target=status_worker_monitor, name="status-worker-monitor", daemon=True
        )
        kafka_thread = threading.Thread(
            target=kafka_monitor, name="kafka-monitor", daemon=True
        )
        monitor_thread.start()
        kafka_thread.start()


        # Upload initial jobs and wait until one is confirmed PROCESSING by both
        # the status endpoint and that worker pod's own log.
        for n in range(1, args.before_failure + 1):
            item = upload(video, n)
            result["uploads"].append(item)
            if item.get("accepted"):
                with lock:
                    jobs[item["job_id"]] = {
                        "sequence": n, "submitted_at": item["submitted_at"],
                        "latest_status": "PENDING", "latest_updated_at": None,
                        "transitions": [],
                    }
            if n < args.before_failure:
                time.sleep(args.upload_interval)

        if not jobs:
            raise RuntimeError("No jobs accepted before fault injection.")
        processing = wait_processing(jobs, lock, stop, 180)
        if not processing:
            raise RuntimeError("No PROCESSING job matched a worker log; no chaos injected.")
        target_job, target_info = processing
        result["chaos"].update(target_job_id=target_job, target_pod=target_info,
                               apply_started_at=now())
        result["job_log_evidence"].append({
            "phase": "before_injection", "observed_at": now(),
            "pod": {k: v for k, v in target_info.items() if k != "job_log_matches"},
            "lines": target_info.get("job_log_matches", []),
        })

        # Observe the target job in worker logs after injection. Seeing the
        # same job start on a different worker UID proves consumer redelivery.
        def target_job_log_monitor():
            seen = set()
            while not stop.is_set():
                for sample in collect_job_log_evidence(target_job):
                    pod = sample["pod"]
                    for log_item in sample["lines"]:
                        line = log_item["line"]
                        key = (pod.get("uid"), line)
                        if key in seen:
                            continue
                        seen.add(key)
                        result["job_log_evidence"].append({
                            "phase": "during_experiment",
                            "observed_at": sample["observed_at"],
                            "log_timestamp": log_item.get("log_timestamp"),
                            "pod": pod, "line": line,
                        })
                stop.wait(args.job_log_poll_interval)

        job_log_thread = threading.Thread(
            target=target_job_log_monitor, name="target-job-log-monitor", daemon=True
        )
        job_log_thread.start()
        chaos_apply_attempted = True
        apply_pod_chaos(target_info["name"])
        injected, state = wait_chaos("all_injected", 60)
        result["chaos"].update(injection_confirmed_at=now() if injected else None,
                               injection_status=state)
        if not injected:
            raise RuntimeError("Chaos Mesh did not report AllInjected.")

        # Keep the workload running during worker restart / Kafka reassignment.
        for n in range(args.before_failure + 1, args.jobs + 1):
            item = upload(video, n)
            result["uploads"].append(item)
            if item.get("accepted"):
                with lock:
                    jobs[item["job_id"]] = {
                        "sequence": n, "submitted_at": item["submitted_at"],
                        "latest_status": "PENDING", "latest_updated_at": None,
                        "transitions": [],
                    }
            if n < args.jobs:
                time.sleep(args.upload_interval)

        # Replacement must have a different UID and the killed UID must be gone.
        deadline = time.monotonic() + args.worker_timeout
        while time.monotonic() < deadline:
            current = [pod_info(p) for p in worker_pods()]
            old_exists = any(p["uid"] == target_info["uid"] for p in current)
            # Pod creation timestamps have only second precision. Compare to
            # apply_started_at (not AllInjected, which may be recorded later
            # within the same second) to avoid rejecting the real replacement.
            injection_time = datetime.fromisoformat(
                result["chaos"]["apply_started_at"]
            ).replace(microsecond=0)
            replacement = next((p for p in current if p["ready"]
                                and p["uid"] != target_info["uid"]
                                and p.get("created_at")
                                and datetime.fromisoformat(
                                    p["created_at"].replace("Z", "+00:00")
                                ) >= injection_time), None)
            if replacement and not old_exists:
                replacement_ready = True
                result["chaos"]["worker_replacement_ready_at"] = now()
                result["chaos"]["worker_replacement"] = replacement
                break
            time.sleep(1)

        recovered, recovery_state = wait_chaos("all_recovered", args.worker_timeout)
        chaos_recovered = recovered
        result["chaos"].update(recovery_confirmed=recovered,
                               recovery_status=recovery_state)

        # Wait until every accepted job reaches COMPLETED or FAILED.
        accepted_count = sum(1 for u in result["uploads"] if u.get("accepted"))
        deadline = time.monotonic() + args.job_timeout
        while time.monotonic() < deadline:
            with lock:
                states = list(jobs.values())
            terminal = sum(s.get("latest_status") in ("COMPLETED", "FAILED") for s in states)
            if len(states) == accepted_count and terminal == accepted_count:
                break
            time.sleep(0.5)

        stop.set()
        if monitor_thread:
            monitor_thread.join(timeout=10)
        if kafka_thread:
            kafka_thread.join(timeout=10)
        if job_log_thread:
            job_log_thread.join(timeout=5)

        # Final concurrent refresh, then output verification for COMPLETED jobs.
        with concurrent.futures.ThreadPoolExecutor(max_workers=20) as pool:
            futures = [pool.submit(get_status, jid) for jid in jobs]
            for future in concurrent.futures.as_completed(futures):
                jid, payload, error = future.result()
                if payload is None:
                    if error:
                        monitor_errors.append(f"final {jid}: {error}")
                    continue
                state = jobs[jid]
                status, updated = payload.get("status", "UNKNOWN"), payload.get("updated_at")
                if status != state.get("latest_status") or updated != state.get("latest_updated_at"):
                    state.setdefault("transitions", []).append({
                        "observed_at": now(), "status": status,
                        "status_updated_at": updated,
                        "conversion_failures": payload.get("conversion_failures"),
                        "final_sample": True,
                    })
                state["latest_status"], state["latest_updated_at"] = status, updated

        result["job_observations"] = jobs
        checks = {jid: verify_output(jid) for jid, s in jobs.items()
                  if s.get("latest_status") == "COMPLETED"}
        result["output_checks"] = checks
        accepted = sum(1 for u in result["uploads"] if u.get("accepted"))
        completed = sum(s.get("latest_status") == "COMPLETED" for s in jobs.values())
        failed = sum(s.get("latest_status") == "FAILED" for s in jobs.values())
        nonterminal = sum(s.get("latest_status") not in ("COMPLETED", "FAILED")
                          for s in jobs.values())
        valid_outputs = sum(c.get("valid", False) for c in checks.values())
        target_job_state = jobs.get(result["chaos"].get("target_job_id"), {})
        target_job_completed = target_job_state.get("latest_status") == "COMPLETED"
        target_uid = (result["chaos"].get("target_pod") or {}).get("uid")
        injection_confirmed_at = result["chaos"].get("injection_confirmed_at")
        injection_time = (datetime.fromisoformat(injection_confirmed_at)
                          if injection_confirmed_at else None)
        def observed_after_injection(event):
            # Use the timestamp emitted by the container runtime, not the time
            # we happened to poll kubectl logs (which can return old log lines).
            observed = event.get("log_timestamp")
            if not observed or injection_time is None:
                return False
            return datetime.fromisoformat(observed.replace("Z", "+00:00")) >= injection_time

        post_injection_processing = [e for e in result["job_log_evidence"]
            if e.get("phase") == "during_experiment"
            and observed_after_injection(e)
            and e.get("pod", {}).get("uid") != target_uid
            and "Processing job" in e.get("line", "")]
        post_injection_commit = [e for e in result["job_log_evidence"]
            if e.get("phase") == "during_experiment"
            and observed_after_injection(e)
            and e.get("pod", {}).get("uid") != target_uid
            and "COMPLETED and committed job" in e.get("line", "")]
        redelivery_confirmed = bool(post_injection_processing)
        result["chaos"]["redelivery_evidence"] = {
            "confirmed": redelivery_confirmed,
            "target_job_completed": target_job_completed,
            "post_injection_processing_events": post_injection_processing,
            "post_injection_commit_events": post_injection_commit,
            "explanation": (
                "The same job was logged as Processing on a different worker UID after injection."
                if redelivery_confirmed else
                "No post-injection Processing log for the target job was observed on another worker UID."
            ),
        }

        workload_ok = (
            accepted == args.jobs and completed == accepted and failed == 0
            and nonterminal == 0 and len(checks) == completed
            and valid_outputs == completed and replacement_ready
            and target_job_completed
        )
        if not workload_ok:
            application_result = "FAILED"
        elif redelivery_confirmed:
            application_result = "PASSED"
        else:
            application_result = "INCONCLUSIVE"

        result["summary"] = {
            "submitted": len(result["uploads"]), "accepted": accepted,
            "upload_failures": len(result["uploads"]) - accepted,
            "completed": completed, "failed": failed, "nonterminal": nonterminal,
            "completed_outputs_checked": len(checks), "valid_outputs": valid_outputs,
            "invalid_outputs": len(checks) - valid_outputs,
            "worker_replacement_ready": replacement_ready,
            "target_job_completed": target_job_completed,
            "redelivery_confirmed": redelivery_confirmed,
            "chaos_mesh_all_recovered": chaos_recovered,
            "monitor_errors_count": len(monitor_errors),
        }
        result["application_result"] = application_result
        result["chaos_mesh_recovery"] = (
            "RECOVERED" if chaos_recovered else "NOT_REPORTED_RECOVERED"
        )
        result["monitor_errors"] = monitor_errors[:100]
        # Chaos Mesh AllRecovered is diagnostic only; it is not an application
        # recovery criterion for this pod-kill experiment.
        result["result"] = application_result

    except Exception as exc:
        result["result"] = "ERROR"
        result["error"] = repr(exc)
        result["monitor_errors"] = monitor_errors[:100]
    finally:
        stop.set()
        if monitor_thread and monitor_thread.is_alive():
            monitor_thread.join(timeout=5)
        if kafka_thread and kafka_thread.is_alive():
            kafka_thread.join(timeout=5)
        if job_log_thread and job_log_thread.is_alive():
            job_log_thread.join(timeout=5)
        if chaos_apply_attempted:
            cleanup = run(["kubectl", "delete", "podchaos", CHAOS_NAME, "-n",
                           CHAOS_NAMESPACE, "--ignore-not-found=true",
                           "--wait=true", "--timeout=60s"], timeout=75, check=False)
            result["chaos_cleanup"] = {
                "returncode": cleanup.returncode, "stdout": cleanup.stdout.strip()[:1000],
                "stderr": cleanup.stderr.strip()[:1000], "completed_at": now(),
            }
        result["finished_at"] = now()
        result["duration_seconds"] = round(time.monotonic() - started, 3)
        path = outdir / "result.json"
        path.write_text(json.dumps(result, indent=2))
        print(json.dumps({"experiment": result["experiment"], "result": result["result"],
                          "application_result": result.get("application_result"),
                          "chaos_mesh_recovery": result.get("chaos_mesh_recovery"),
                          "result_file": str(path), "summary": result.get("summary", {}),
                          "error": result.get("error")}, indent=2))
    return {"PASSED": 0, "FAILED": 1, "INCONCLUSIVE": 2, "ERROR": 3}.get(
        result["result"], 3
    )


if __name__ == "__main__":
    raise SystemExit(main())
