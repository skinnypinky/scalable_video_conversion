#!/usr/bin/env python3
"""Partition one Kafka broker from the other two while submitting video jobs.

Run from the repository root:
  python -m tests.chaos.runner.run_kafka_network_partition_under_load

By default the experiment isolates kafka-broker-1 from kafka-broker-0 and
kafka-broker-2 for 30 seconds. Environment selectors support other layouts.
It does not intentionally kill brokers or partition workers from Kafka.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import json
import os
import subprocess
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests
from tests.config import API_URL, CHAOS_NAMESPACE, K8S_NAMESPACE, RESULTS_DIR, VIDEO_DIR
from tests.chaos.runner.run_kafka_broker_failure_under_load import (
    parse_quorum, parse_partition_isr,
)

EXPERIMENT = "kafka-network-partition-under-load"
CHAOS_NAME = "kafka-broker-network-partition-" + uuid.uuid4().hex[:8]
BROKER_SELECTOR = os.getenv("KAFKA_POD_SELECTOR", "app=kafka-portable")
TARGET_SELECTOR = os.getenv("KAFKA_TARGET_SELECTOR",
                            "statefulset.kubernetes.io/pod-name=kafka-broker-1")
KAFKA_CLI_POD = os.getenv("BROKER_CLI_POD", "kafka-broker-0")
KAFKA_GROUP = "ffmpeg-workers"
KAFKA_TOPIC = "video-jobs"
WORKER_LABEL = "app=ffmpeg-worker"
STATUS_POLL_INTERVAL = 0.5
KAFKA_MONITOR_INTERVAL = 5.0
HTTP_TIMEOUT = 15
UPLOAD_HTTP_TIMEOUT = HTTP_TIMEOUT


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
            "created_at": md.get("creationTimestamp"),
            "container_restarts": {c["name"]: c.get("restartCount", 0)
                                   for c in st.get("containerStatuses", [])}}


def broker_pods() -> list[dict[str, Any]]:
    data = kubectl_json(["get", "pods", "-n", K8S_NAMESPACE,
                         "-l", BROKER_SELECTOR, "-o", "json"])
    return data.get("items", [])


def broker_topology() -> tuple[list[dict[str, Any]], str, list[str]]:
    brokers = [pod_info(p) for p in broker_pods()
               if not p["metadata"].get("deletionTimestamp")]
    targets = kubectl_json(["get", "pods", "-n", K8S_NAMESPACE,
                            "-l", TARGET_SELECTOR, "-o", "json"])["items"]
    names = {p["name"] for p in brokers}
    selected = [p["metadata"]["name"] for p in targets
                if not p["metadata"].get("deletionTimestamp")]
    if len(brokers) != 3 or not all(p["ready"] and p["phase"] == "Running"
                                    for p in brokers):
        raise RuntimeError("Expected exactly three Ready Kafka brokers")
    if len(selected) != 1 or selected[0] not in names:
        raise RuntimeError("Target selector must identify exactly one of the brokers")
    isolated = selected[0]
    peers = sorted(names - {isolated})
    if KAFKA_CLI_POD not in peers:
        raise RuntimeError("Inspection broker must be a surviving peer")
    return brokers, isolated, peers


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
    record: dict[str, Any] = {"sequence": sequence, "submitted_at": now()}
    try:
        with video.open("rb") as f:
            response = requests.post(
                f"{API_URL.rstrip('/')}/upload",
                files={"file": (video.name, f, "video/mp4")}, timeout=UPLOAD_HTTP_TIMEOUT)
        record["upload_latency_seconds"] = round(time.monotonic() - started, 3)
        try:
            body = response.json()
        except ValueError:
            body = {}
        record["http_status"] = response.status_code
        if response.status_code == 202 and body.get("job_id"):
            record.update(accepted=True, job_id=str(body["job_id"]))
        else:
            record.update(accepted=False,
                          error=str(body.get("detail", response.text[:300])))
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
            return {"valid": size > 0 and first.startswith(b"\x1aE\xdf\xa3"),
                    "webm_signature": first.startswith(b"\x1aE\xdf\xa3"),
                    "size_bytes": size, "http_status": r.status_code}
    except Exception as exc:
        return {"valid": False, "error": repr(exc)}


def network_manifest(duration: str, isolated: str, peers: list[str]) -> dict[str, Any]:
    # Only inter-broker traffic is selected.
    return {
        "apiVersion": "chaos-mesh.org/v1alpha1",
        "kind": "NetworkChaos",
        "metadata": {"name": CHAOS_NAME, "namespace": CHAOS_NAMESPACE},
        "spec": {
            "action": "partition",
            "mode": "all",
            "selector": {
                "namespaces": [K8S_NAMESPACE],
                "pods": {K8S_NAMESPACE: [isolated]},
            },
            "direction": "both",
            "target": {
                "mode": "all",
                "selector": {
                    "namespaces": [K8S_NAMESPACE],
                    "pods": {K8S_NAMESPACE: peers},
                },
            },
            "duration": duration,
        },
    }


def chaos_state() -> dict[str, Any]:
    p = run(["kubectl", "get", "networkchaos", CHAOS_NAME,
             "-n", CHAOS_NAMESPACE, "-o", "json"], check=False)
    if p.returncode:
        return {"exists": False, "error": p.stderr.strip()[:300]}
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


def wait_chaos(key: str, timeout: int) -> tuple[bool, dict[str, Any]]:
    deadline, state = time.monotonic() + timeout, {}
    while time.monotonic() < deadline:
        state = chaos_state()
        if state.get(key):
            return True, state
        time.sleep(0.5)
    return False, state


def kafka_snapshot() -> dict[str, Any]:
    commands = {
        "quorum": ["/opt/kafka/bin/kafka-metadata-quorum.sh", "--bootstrap-server",
                   "kafka:9092", "describe", "--status"],
        "topic": ["/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server",
                  "kafka:9092", "--describe", "--topic", KAFKA_TOPIC],
        "consumer_group": ["/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server",
                           "kafka:9092", "--describe", "--group", KAFKA_GROUP],
    }
    sample: dict[str, Any] = {"observed_at": now()}
    for key, command in commands.items():
        command_started = time.monotonic()
        p = run(["kubectl", "exec", "-n", K8S_NAMESPACE, KAFKA_CLI_POD, "-c", "kafka",
                 "--", *command], timeout=20, check=False)
        sample[key] = {"returncode": p.returncode,
                       "output": p.stdout.strip(),
                       "error": p.stderr.strip(),
                       "observed_at": now(),
                       "duration_seconds": round(time.monotonic() - command_started, 3)}
    return sample


def parsed_health(sample: dict[str, Any]) -> dict[str, Any]:
    def adapt(key: str) -> dict[str, Any]:
        item = sample[key]
        return {"returncode": item["returncode"], "stdout": item["output"],
                "stderr": item["error"], "timestamp": item["observed_at"],
                "duration_seconds": item["duration_seconds"]}
    quorum = parse_quorum(adapt("quorum"))
    isr = parse_partition_isr(adapt("topic"))
    return {"quorum": quorum, "isr": isr,
            "healthy": quorum["available"] and quorum["voter_count"] == 3
                       and isr["full_isr"]}


def broker_signature(brokers: list[dict[str, Any]]) -> dict[str, Any]:
    return {p["name"]: (p["uid"], p["container_restarts"]) for p in brokers}


def main() -> int:
    global UPLOAD_HTTP_TIMEOUT
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--video")
    parser.add_argument("--jobs", type=int, default=20)
    parser.add_argument("--before-partition", type=int, default=3)
    parser.add_argument("--upload-interval", type=float, default=2.0)
    parser.add_argument("--partition-duration", default="30s")
    parser.add_argument("--job-timeout", type=int, default=600)
    parser.add_argument("--recovery-timeout", type=int, default=180)
    parser.add_argument("--upload-http-timeout", type=float, default=HTTP_TIMEOUT)
    args = parser.parse_args()
    UPLOAD_HTTP_TIMEOUT = args.upload_http_timeout
    if args.jobs < 2 or not 1 <= args.before_partition < args.jobs:
        parser.error("--jobs must be >= 2 and --before-partition between 1 and jobs-1")

    started = time.monotonic()
    video = choose_video(args.video)
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
    outdir = Path(RESULTS_DIR) / f"{EXPERIMENT}-{run_id}"
    outdir.mkdir(parents=True, exist_ok=True)
    result: dict[str, Any] = {
        "experiment": EXPERIMENT, "run_id": run_id, "started_at": now(),
        "api_url": API_URL, "video": str(video),
        "configuration": {"jobs": args.jobs, "before_partition": args.before_partition,
                          "upload_interval_seconds": args.upload_interval,
                          "partition_duration": args.partition_duration,
                          "job_timeout_seconds": args.job_timeout,
                         "upload_http_timeout_seconds": UPLOAD_HTTP_TIMEOUT,
                          "broker_selector": BROKER_SELECTOR,
                          "target_selector": TARGET_SELECTOR,
                          "inspection_broker": KAFKA_CLI_POD},
        "baseline_brokers": [], "baseline_workers": [], "uploads": [],
        "job_observations": {}, "kafka_observations": [], "worker_events": [],
        "broker_events": [], "chaos": {}, "result": "NOT_RUN",
    }
    jobs: dict[str, dict[str, Any]] = {}
    lock = threading.Lock()
    stop = threading.Event()
    errors: list[str] = []
    monitor_threads: list[threading.Thread] = []
    chaos_applied = False
    try:
        baseline_brokers, isolated, peers = broker_topology()
        result["configuration"].update(isolated_broker=isolated, partitioned_from=peers)
        baseline_workers = [pod_info(p) for p in worker_pods()]
        result["baseline_brokers"] = baseline_brokers
        result["baseline_workers"] = baseline_workers
        result["baseline_kafka"] = parsed_health(kafka_snapshot())
        if not result["baseline_kafka"]["healthy"]:
            raise RuntimeError("Kafka baseline quorum/ISR is not healthy")
        if not any(p["ready"] for p in baseline_workers):
            raise RuntimeError("No Ready ffmpeg-worker pod at experiment start.")
        existing = run(["kubectl", "get", "networkchaos", CHAOS_NAME,
                        "-n", CHAOS_NAMESPACE], check=False)
        if existing.returncode == 0:
            raise RuntimeError(f"NetworkChaos {CHAOS_NAME} already exists; inspect/delete it first.")

        def status_monitor() -> None:
            last_worker_signature = None
            with concurrent.futures.ThreadPoolExecutor(max_workers=20) as pool:
                while not stop.is_set():
                    with lock:
                        ids = list(jobs)
                    futures = [pool.submit(get_status, jid) for jid in ids]
                    for future in concurrent.futures.as_completed(futures):
                        jid, payload, error = future.result()
                        if payload is None:
                            if error and len(errors) < 100:
                                errors.append(f"status {jid}: {error}")
                            continue
                        with lock:
                            state = jobs.get(jid)
                            if state is None:
                                continue
                            status, updated = payload.get("status", "UNKNOWN"), payload.get("updated_at")
                            if status != state.get("latest_status") or updated != state.get("latest_updated_at"):
                                state.setdefault("transitions", []).append({
                                    "observed_at": now(), "status": status,
                                    "status_updated_at": updated,
                                    "conversion_failures": payload.get("conversion_failures")})
                            state["latest_status"], state["latest_updated_at"] = status, updated
                    try:
                        current = [pod_info(p) for p in worker_pods()]
                        signature = tuple(sorted((p["uid"], p["phase"], p["ready"]) for p in current))
                        if signature != last_worker_signature:
                            result["worker_events"].append({"observed_at": now(), "pods": current})
                            last_worker_signature = signature
                    except Exception as exc:
                        if len(errors) < 100:
                            errors.append(f"worker monitor: {exc!r}")
                    try:
                        brokers = [pod_info(p) for p in broker_pods()]
                        result["broker_events"].append({"observed_at": now(), "pods": brokers})
                    except Exception as exc:
                        if len(errors) < 100:
                            errors.append(f"broker monitor: {exc!r}")
                    stop.wait(STATUS_POLL_INTERVAL)

        def kafka_monitor() -> None:
            while not stop.is_set():
                try:
                    result["kafka_observations"].append(kafka_snapshot())
                except Exception as exc:
                    if len(errors) < 100:
                        errors.append(f"Kafka monitor: {exc!r}")
                stop.wait(KAFKA_MONITOR_INTERVAL)

        t1 = threading.Thread(target=status_monitor, name="job-status-monitor", daemon=True)
        t2 = threading.Thread(target=kafka_monitor, name="kafka-health-monitor", daemon=True)
        monitor_threads = [t1, t2]
        for thread in monitor_threads:
            thread.start()

        def submit_one(sequence: int) -> None:
            item = upload(video, sequence)
            result["uploads"].append(item)
            if item.get("accepted"):
                with lock:
                    jobs[item["job_id"]] = {
                        "sequence": sequence, "submitted_at": item["submitted_at"],
                        "latest_status": "PENDING", "latest_updated_at": None,
                        "transitions": []}

        for sequence in range(1, args.before_partition + 1):
            submit_one(sequence)
            if sequence < args.before_partition:
                time.sleep(args.upload_interval)
        if len(jobs) != args.before_partition:
            raise RuntimeError("Not all initial uploads were acknowledged")
        # Wait until at least one pre-partition job is actively processing.
        deadline = time.monotonic() + 180
        active_job = None
        while time.monotonic() < deadline:
            with lock:
                active_job = next((jid for jid, state in jobs.items()
                                   if state.get("latest_status") == "PROCESSING"), None)
            if active_job:
                break
            time.sleep(0.5)
        if not active_job:
            raise RuntimeError("No job reached PROCESSING before partition; no fault injected.")
        result["chaos"].update(active_job_id=active_job, apply_started_at=now())

        current, current_target, current_peers = broker_topology()
        if (broker_signature(current) != broker_signature(baseline_brokers)
                or current_target != isolated or current_peers != peers):
            raise RuntimeError("Broker topology changed before injection")
        manifest = network_manifest(args.partition_duration, isolated, peers)
        result["chaos"]["manifest"] = manifest
        chaos_applied = True
        run(["kubectl", "create", "-f", "-"], input_text=json.dumps(manifest))
        injected, injection_state = wait_chaos("all_injected", 60)
        result["chaos"].update(injection_confirmed=injected,
                               injection_confirmed_at=now() if injected else None,
                               injection_status=injection_state)
        if not injected:
            raise RuntimeError("NetworkChaos was applied but AllInjected was not observed.")

        for sequence in range(args.before_partition + 1, args.jobs + 1):
            submit_one(sequence)
            if sequence < args.jobs:
                time.sleep(args.upload_interval)

        # Require the timed partition to report recovery, independently of
        # application completion and the final Kafka health check.
        recovered, recovery_state = wait_chaos("all_recovered", args.recovery_timeout)
        result["chaos"].update(recovery_confirmed=recovered,
                               recovery_status=recovery_state)

        deadline = time.monotonic() + args.job_timeout
        while time.monotonic() < deadline:
            with lock:
                states = list(jobs.values())
            accepted_count = sum(1 for u in result["uploads"] if u.get("accepted"))
            terminal = sum(s.get("latest_status") in ("COMPLETED", "FAILED") for s in states)
            if len(states) == accepted_count and terminal == accepted_count:
                break
            time.sleep(0.5)

        stop.set()
        for thread in monitor_threads:
            thread.join(timeout=75)
        if any(thread.is_alive() for thread in monitor_threads):
            raise RuntimeError("Monitor did not stop before final checks")

        # Final status refresh avoids relying solely on the last monitor cycle.
        with concurrent.futures.ThreadPoolExecutor(max_workers=20) as pool:
            futures = [pool.submit(get_status, jid) for jid in jobs]
            for future in concurrent.futures.as_completed(futures):
                jid, payload, error = future.result()
                if payload is not None:
                    state = jobs[jid]
                    status, updated = payload.get("status", "UNKNOWN"), payload.get("updated_at")
                    if status != state.get("latest_status") or updated != state.get("latest_updated_at"):
                        state.setdefault("transitions", []).append({
                            "observed_at": now(), "status": status,
                            "status_updated_at": updated, "final_sample": True})
                    state["latest_status"], state["latest_updated_at"] = status, updated
                elif error:
                    errors.append(f"final {jid}: {error}")

        result["job_observations"] = jobs
        accepted = sum(1 for item in result["uploads"] if item.get("accepted"))
        completed_ids = [jid for jid, state in jobs.items()
                         if state.get("latest_status") == "COMPLETED"]
        failed = sum(state.get("latest_status") == "FAILED" for state in jobs.values())
        nonterminal = sum(state.get("latest_status") not in ("COMPLETED", "FAILED")
                          for state in jobs.values())
        checks = {jid: verify_output(jid) for jid in completed_ids}
        result["output_checks"] = checks
        valid_outputs = sum(bool(check.get("valid") and check.get("webm_signature"))
                            for check in checks.values())

        quorum_samples = [s.get("quorum", {}) for s in result["kafka_observations"]]
        quorum_successes = sum(q.get("returncode") == 0 for q in quorum_samples)
        quorum_failures = sum(q.get("returncode") != 0 for q in quorum_samples)
        topic_samples = [s.get("topic", {}) for s in result["kafka_observations"]]
        topic_successes = sum(t.get("returncode") == 0 for t in topic_samples)
        final_brokers = [pod_info(p) for p in broker_pods()]
        result["final_brokers"] = final_brokers
        all_brokers_ready = (len(final_brokers) == 3 and
                             all(p["ready"] and p["phase"] == "Running"
                                 for p in final_brokers))
        brokers_unchanged = broker_signature(final_brokers) == broker_signature(baseline_brokers)
        workload_ok = (accepted == args.jobs and len(jobs) == accepted
                       and len(completed_ids) == accepted and failed == 0
                       and nonterminal == 0 and valid_outputs == accepted
                       and all_brokers_ready)
        # Intermediate CLI samples are diagnostic. Final health is checked
        # after cleanup; recovery and workload correctness are required.
        result["summary"] = {
            "submitted": len(result["uploads"]), "accepted": accepted,
            "upload_failures": len(result["uploads"]) - accepted,
            "completed": len(completed_ids), "failed": failed,
            "nonterminal": nonterminal, "valid_outputs": valid_outputs,
            "quorum_samples": len(quorum_samples),
            "quorum_command_successes": quorum_successes,
            "quorum_command_failures": quorum_failures,
            "topic_description_successes": topic_successes,
            "all_brokers_ready_at_end": all_brokers_ready,
            "brokers_unchanged_at_end": brokers_unchanged,
            "chaos_injection_confirmed": injected,
            "chaos_recovery_confirmed": recovered,
            "monitor_errors_count": len(errors),
        }
        if not workload_ok or not injected or not recovered or not brokers_unchanged:
            result["result"] = "FAILED"
        else:
            result["result"] = "PASSED"
        result["monitor_errors"] = errors[:100]
    except Exception as exc:
        stop.set()
        for thread in monitor_threads:
            thread.join(timeout=5)
        result["result"] = "ERROR"
        result["error"] = repr(exc)
        result["job_observations"] = jobs
        result["monitor_errors"] = errors[:100]
    finally:
        stop.set()
        if chaos_applied:
            try:
                deleted = run(["kubectl", "delete", "networkchaos", CHAOS_NAME,
                               "-n", CHAOS_NAMESPACE, "--ignore-not-found=true",
                               "--wait=true", "--timeout=60s"],
                              timeout=75, check=False)
                result["cleanup"] = {"success": deleted.returncode == 0,
                                     "stdout": deleted.stdout.strip(),
                                     "stderr": deleted.stderr.strip()}
            except Exception as exc:
                result["cleanup"] = {"success": False, "error": repr(exc)}
        else:
            result["cleanup"] = {"attempted": False}
    # Collect final diagnostics regardless of experiment outcome.
    diagnostic_errors = []

    if not result["cleanup"].get("success"):
        if result["cleanup"].get("attempted") is not False:
            diagnostic_errors.append("NetworkChaos cleanup failed")

    try:
        result["final_kafka"] = parsed_health(kafka_snapshot())
        if not result["final_kafka"]["healthy"]:
            diagnostic_errors.append("Final Kafka health check failed")
    except Exception as exc:
        diagnostic_errors.append(f"Final Kafka diagnostics: {exc!r}")

    try:
        final, _, _ = broker_topology()
        result["final_brokers"] = final

        baseline = locals().get("baseline_brokers")
        if baseline is not None:
            if broker_signature(final) != broker_signature(baseline):
                diagnostic_errors.append("Broker continuity check failed")
    except Exception as exc:
        diagnostic_errors.append(f"Final broker diagnostics: {exc!r}")

    result["final_diagnostic_errors"] = diagnostic_errors

    # Final diagnostics may invalidate a successful experiment,
    # but must never overwrite an existing failure or error.
    if result["result"] == "PASSED" and diagnostic_errors:
        result["result"] = "FAILED"
        result["error"] = "; ".join(diagnostic_errors)

    result["finished_at"] = now()
    result["duration_seconds"] = round(time.monotonic() - started, 2)
    (outdir / "result.json").write_text(json.dumps(result, indent=2))
    print(json.dumps({"experiment": EXPERIMENT, "result": result["result"],
                      "result_file": str(outdir / "result.json"),
                      "summary": result.get("summary", {}),
                      "cleanup": result["cleanup"],
                      "error": result.get("error")}, indent=2))
    return {"PASSED": 0, "FAILED": 1, "ERROR": 2}.get(result["result"], 2)


if __name__ == "__main__":
    raise SystemExit(main())
