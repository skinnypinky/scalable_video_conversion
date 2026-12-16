#!/usr/bin/env python3
"""
Kafka broker failure under application load.

Monitors concurrently:
  * REST job status (0.2s polling)
  * KRaft quorum status
  * video-jobs partition leaders and ISR
  * workload submission and broker replacement

Run from the repository root:
    python tests/chaos/runner/run_kafka_broker_failure_under_load.py
"""

from __future__ import annotations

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
import sys

import requests

PROJECT_ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(PROJECT_ROOT))

from tests.config import (
    API_URL,
    CHAOS_NAMESPACE,
    K8S_NAMESPACE,
    KAFKA_PARTITIONS,
    KAFKA_TOPIC,
    RESULTS_DIR,
    VIDEO_DIR,
)

# Experiment settings
POLL_INTERVAL = 0.2
TOTAL_JOBS = 20
JOBS_BEFORE_FAILURE = 3
UPLOAD_INTERVAL = 2.0
JOB_TIMEOUT = 600
KAFKA_RECOVERY_TIMEOUT = 180
BROKER_READY_TIMEOUT = 180

BROKER_SELECTOR = os.getenv("KAFKA_TARGET_SELECTOR",
    "statefulset.kubernetes.io/pod-name=kafka-broker-1")
KAFKA_CLI_POD = os.getenv("BROKER_CLI_POD", "kafka-broker-0")
CHAOS_NAME = "kafka-broker-kill-" + uuid.uuid4().hex[:8]
VIDEO_FILE = Path(os.getenv("CHAOS_VIDEO", str(Path(VIDEO_DIR) / "video.mp4")))

TERMINAL_STATES = {"COMPLETED", "FAILED"}
STOP_MONITORS = threading.Event()
STATE_LOCK = threading.Lock()


def now() -> str:
    return datetime.now(timezone.utc).isoformat()


def elapsed(start: float) -> float:
    return round(time.monotonic() - start, 3)


def run_command(
    command: list[str],
    *,
    timeout: int = 20,
    check: bool = True,
    input_text: str | None = None,
) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(
        command,
        capture_output=True,
        input=input_text,
        text=True,
        timeout=timeout,
    )
    if check and result.returncode != 0:
        raise RuntimeError(
            f"Command failed ({result.returncode}): {' '.join(command)}\n"
            f"stdout: {result.stdout}\nstderr: {result.stderr}"
        )
    return result


def kubectl_json(*args: str) -> dict[str, Any]:
    result = run_command(["kubectl", *args, "-o", "json"])
    return json.loads(result.stdout)


def get_pod(name: str) -> dict[str, Any]:
    return kubectl_json("-n", K8S_NAMESPACE, "get", "pod", name)


def target_pod_name() -> str:
    items = kubectl_json("-n", K8S_NAMESPACE, "get", "pods",
                         "-l", BROKER_SELECTOR)["items"]
    live = [p for p in items if not p["metadata"].get("deletionTimestamp")]
    if len(live) != 1:
        raise RuntimeError(f"Expected one live broker for {BROKER_SELECTOR}")
    return live[0]["metadata"]["name"]


def pod_uid_and_ready(name: str | None = None) -> tuple[str | None, bool]:
    try:
        pod = get_pod(name or target_pod_name())
    except Exception:
        return None, False

    uid = pod.get("metadata", {}).get("uid")
    ready = any(
        c.get("type") == "Ready" and c.get("status") == "True"
        for c in pod.get("status", {}).get("conditions", [])
    )
    return uid, ready


def wait_for_chaos_injected(timeout: int = 60) -> tuple[bool, float | None]:
    start = time.monotonic()
    while time.monotonic() - start < timeout:
        result = run_command(
            [
                "kubectl", "-n", CHAOS_NAMESPACE,
                "get", "podchaos", CHAOS_NAME, "-o", "json",
            ],
            check=False,
        )
        if result.returncode == 0:
            try:
                obj = json.loads(result.stdout)
                conditions = obj.get("status", {}).get("conditions", [])
                if any(
                    c.get("type") == "AllInjected" and c.get("status") == "True"
                    for c in conditions
                ):
                    return True, elapsed(start)
            except json.JSONDecodeError:
                pass
        time.sleep(POLL_INTERVAL)
    return False, None


def kafka_exec(script_name: str, args: list[str], timeout: int = 15) -> dict[str, Any]:
    command = [
        "kubectl", "exec", "-n", K8S_NAMESPACE, KAFKA_CLI_POD, "--",
        f"/opt/kafka/bin/{script_name}", *args,
    ]
    started = time.monotonic()
    result = run_command(command, timeout=timeout, check=False)
    return {
        "timestamp": now(),
        "duration_seconds": round(time.monotonic() - started, 3),
        "returncode": result.returncode,
        "stdout": result.stdout.strip(),
        "stderr": result.stderr.strip(),
    }


def parse_quorum(sample: dict[str, Any]) -> dict[str, Any]:
    output = sample["stdout"]
    fields: dict[str, Any] = {}
    patterns = {
        "leader_id": r"(?m)^\s*LeaderId:\s*(-?\d+)",
        "leader_epoch": r"(?m)^\s*LeaderEpoch:\s*(\d+)",
        "high_watermark": r"(?m)^\s*HighWatermark:\s*(-?\d+)",
    }
    for key, pattern in patterns.items():
        match = re.search(pattern, output)
        fields[key] = int(match.group(1)) if match else None

    voters_match = re.search(r"(?m)^\s*CurrentVoters:\s*(.+)$", output)
    voters_text = voters_match.group(1).strip() if voters_match else ""
    try:
        voters = json.loads(voters_text)
        voter_ids = [int(v["id"] if isinstance(v, dict) else v) for v in voters]
    except (ValueError, TypeError, KeyError):
        voter_ids = []

    # Kafka CLI versions may render CurrentVoters as either a list of objects
    # or a compact list. A successful command plus a known leader is the
    # primary quorum signal; voter count is retained for diagnosis.
    fields["current_voters"] = voter_ids
    fields["voter_count"] = len(voter_ids) if voters_text else None
    fields["available"] = (
        sample["returncode"] == 0
        and fields["leader_id"] is not None
        and fields["leader_id"] >= 0
        and fields["high_watermark"] is not None
    )
    fields["raw_output"] = output
    fields["error"] = sample["stderr"] or None
    fields["timestamp"] = sample["timestamp"]
    fields["command_duration_seconds"] = sample["duration_seconds"]
    return fields


def parse_partition_isr(sample: dict[str, Any]) -> dict[str, Any]:
    partitions: dict[int, dict[str, Any]] = {}
    # Typical output:
    # Topic: video-jobs Partition: 0 Leader: 1 Replicas: 0,1,2 Isr: 0,1,2
    pattern = re.compile(
        r"Topic:\s*(?P<topic>\S+)\s+Partition:\s*(?P<partition>\d+)"
        r".*?Leader:\s*(?P<leader>-?\d+)"
        r".*?Replicas:\s*(?P<replicas>[\d,]+)"
        r".*?Isr:\s*(?P<isr>[\d,]*)"
    )
    for line in sample["stdout"].splitlines():
        match = pattern.search(line)
        if not match:
            continue
        partition = int(match.group("partition"))
        replicas = [int(x) for x in match.group("replicas").split(",") if x]
        isr = [int(x) for x in match.group("isr").split(",") if x]
        partitions[partition] = {
            "leader": int(match.group("leader")),
            "replicas": replicas,
            "isr": isr,
            "isr_count": len(isr),
            "has_leader": int(match.group("leader")) >= 0,
            "full_isr": len(replicas) == 3 and len(set(isr)) == 3
            and set(isr) == set(replicas) and int(match.group("leader")) in isr,
        }

    expected = set(range(KAFKA_PARTITIONS))
    observed = set(partitions)
    all_partitions_present = expected == observed
    full_isr = (
        sample["returncode"] == 0
        and all_partitions_present
        and all(partitions[p]["has_leader"] and partitions[p]["full_isr"]
                for p in expected)
    )
    return {
        "timestamp": sample["timestamp"],
        "command_duration_seconds": sample["duration_seconds"],
        "returncode": sample["returncode"],
        "partition_count": len(partitions),
        "expected_partition_count": KAFKA_PARTITIONS,
        "all_partitions_present": all_partitions_present,
        "full_isr": full_isr,
        "partitions_with_leader": sum(p["has_leader"] for p in partitions.values()),
        "partitions_with_full_isr": sum(p["full_isr"] for p in partitions.values()),
        "partitions": {str(k): v for k, v in sorted(partitions.items())},
        "raw_output": sample["stdout"],
        "error": sample["stderr"] or None,
    }


def kafka_snapshot() -> dict[str, Any]:
    quorum_raw = kafka_exec(
        "kafka-metadata-quorum.sh",
        ["--bootstrap-server", "kafka:9092", "describe", "--status"],
    )
    topic_raw = kafka_exec(
        "kafka-topics.sh",
        ["--bootstrap-server", "kafka:9092", "--describe", "--topic", KAFKA_TOPIC],
    )
    return {
        "timestamp": now(),
        "quorum": parse_quorum(quorum_raw),
        "isr": parse_partition_isr(topic_raw),
    }


def monitor_kafka(result: dict[str, Any], start: float) -> None:
    while not STOP_MONITORS.is_set():
        sample_started = time.monotonic()
        injection_confirmed = result.get("chaos_injection_confirmed_at") is not None
        try:
            snapshot = kafka_snapshot()
        except Exception as exc:
            snapshot = {
                "timestamp": now(),
                "quorum": {"available": False, "error": str(exc)},
                "isr": {"full_isr": False, "error": str(exc)},
            }

        with STATE_LOCK:
            result["kafka_observations"].append({
                "elapsed_seconds": elapsed(start),
                **snapshot,
            })

            # Quorum may remain available throughout a single-broker failure.
            # Record availability after injection, and only call it a recovery
            # if an actual quorum outage was observed first.
            if injection_confirmed:
                quorum_available = snapshot.get("quorum", {}).get("available", False)
                if not quorum_available and result["recovery"]["quorum_degraded_observed_at"] is None:
                    result["recovery"]["quorum_degraded_observed_at"] = snapshot["timestamp"]
                if quorum_available:
                    if result["recovery"]["quorum_available_after_injection_at"] is None:
                        result["recovery"]["quorum_available_after_injection_at"] = snapshot["timestamp"]
                    if (
                        result["recovery"]["quorum_degraded_observed_at"] is not None
                        and result["recovery"]["quorum_recovered_at"] is None
                    ):
                        result["recovery"]["quorum_recovered_at"] = snapshot["timestamp"]
                        result["recovery"]["quorum_recovered_elapsed_seconds"] = elapsed(start)

                isr_full = snapshot.get("isr", {}).get("full_isr", False)
                if not isr_full and result["recovery"]["isr_degraded_observed_at"] is None:
                    result["recovery"]["isr_degraded_observed_at"] = snapshot["timestamp"]
                if isr_full:
                    if result["recovery"]["full_isr_observed_after_injection_at"] is None:
                        result["recovery"]["full_isr_observed_after_injection_at"] = snapshot["timestamp"]
                    if (
                        result["recovery"]["isr_degraded_observed_at"] is not None
                        and result["recovery"]["full_isr_recovered_at"] is None
                    ):
                        result["recovery"]["full_isr_recovered_at"] = snapshot["timestamp"]
                        result["recovery"]["full_isr_recovered_elapsed_seconds"] = elapsed(start)

        remaining = POLL_INTERVAL - (time.monotonic() - sample_started)
        STOP_MONITORS.wait(max(0, remaining))


def poll_job_statuses(
    result: dict[str, Any],
    accepted_jobs: dict[str, dict[str, Any]],
    start: float,
) -> None:
    while not STOP_MONITORS.is_set():
        cycle_started = time.monotonic()
        with STATE_LOCK:
            job_ids = list(accepted_jobs)

        for job_id in job_ids:
            with STATE_LOCK:
                job = accepted_jobs.get(job_id)
                if not job or job.get("status") in TERMINAL_STATES:
                    continue

            try:
                response = requests.get(
                    f"{API_URL}/status/{job_id}",
                    timeout=5,
                )
                observation = {
                    "timestamp": now(),
                    "http_status": response.status_code,
                }
                if response.ok:
                    payload = response.json()
                    state = str(payload.get("status", "UNKNOWN")).upper()
                    observation["status"] = state
                    observation["updated_at"] = payload.get("updated_at")
                    observation["response"] = payload

                    with STATE_LOCK:
                        current = accepted_jobs[job_id]
                        current["status"] = state
                        current["last_observed_at"] = observation["timestamp"]
                        current["status_updated_at"] = payload.get("updated_at")
                        if state in TERMINAL_STATES and not current.get("terminal_observed_at"):
                            current["terminal_observed_at"] = observation["timestamp"]
                            current["terminal_elapsed_seconds"] = elapsed(start)
                            current["terminal_state"] = state
                else:
                    observation["error"] = response.text[:500]
            except Exception as exc:
                observation = {
                    "timestamp": now(),
                    "error": str(exc),
                }

            with STATE_LOCK:
                result["job_status_observations"].append({
                    "job_id": job_id,
                    "elapsed_seconds": elapsed(start),
                    **observation,
                })

        remaining = POLL_INTERVAL - (time.monotonic() - cycle_started)
        STOP_MONITORS.wait(max(0, remaining))


def submit_job(
    session: requests.Session,
    result: dict[str, Any],
    accepted_jobs: dict[str, dict[str, Any]],
    index: int,
    start: float,
    phase: str,
) -> None:
    upload_started_at = now()
    upload_started = time.monotonic()
    with VIDEO_FILE.open("rb") as video:
        response = session.post(
            f"{API_URL}/upload",
            files={"file": (VIDEO_FILE.name, video, "video/mp4")},
            timeout=60,
        )
    duration = round(time.monotonic() - upload_started, 3)

    entry: dict[str, Any] = {
        "index": index,
        "phase": phase,
        "submitted_at": upload_started_at,
        "elapsed_seconds": elapsed(start),
        "http_status": response.status_code,
        "upload_duration_seconds": duration,
    }

    if response.status_code == 202:
        payload = response.json()
        job_id = str(payload["job_id"])
        entry.update({"job_id": job_id, "accepted": True})
        with STATE_LOCK:
            accepted_jobs[job_id] = {
                "job_id": job_id,
                "index": index,
                "phase": phase,
                "submitted_at": upload_started_at,
                "status": str(payload.get("status", "PENDING")).upper(),
                "upload_duration_seconds": duration,
            }
    else:
        entry.update({
            "accepted": False,
            "response_body": response.text[:1000],
        })

    with STATE_LOCK:
        result["uploads"].append(entry)


def wait_for_broker_replacement(
    original_uid: str,
    result: dict[str, Any],
    start: float,
) -> bool:
    deadline = time.monotonic() + BROKER_READY_TIMEOUT
    while time.monotonic() < deadline:
        uid, ready = pod_uid_and_ready()
        if uid and uid != original_uid and ready:
            result["broker_recovery"] = {
                "replacement_uid": uid,
                "ready_detected_at": now(),
                "ready_elapsed_seconds": elapsed(start),
                "replaced": True,
                "ready": True,
            }
            return True
        time.sleep(POLL_INTERVAL)

    result["broker_recovery"] = {
        "replacement_uid": None,
        "ready_detected_at": None,
        "ready_elapsed_seconds": None,
        "replaced": False,
        "ready": False,
    }
    return False


def wait_for_kafka_recovery(result: dict[str, Any], timeout: int) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            snapshot = kafka_snapshot()
            result["post_replacement_kafka"] = snapshot
            if snapshot["quorum"]["available"] and snapshot["isr"]["full_isr"]:
                return True
        except Exception as exc:
            result["post_replacement_kafka_error"] = repr(exc)
        time.sleep(2)
    return False


def wait_for_jobs(
    accepted_jobs: dict[str, dict[str, Any]],
    timeout: int,
) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with STATE_LOCK:
            jobs = list(accepted_jobs.values())
        if jobs and all(j.get("status") in TERMINAL_STATES for j in jobs):
            return True
        time.sleep(POLL_INTERVAL)
    return False


def cleanup_chaos(result: dict[str, Any]) -> bool:
    deleted = run_command(
        ["kubectl", "-n", CHAOS_NAMESPACE, "delete", "podchaos",
         CHAOS_NAME, "--ignore-not-found=true", "--wait=true", "--timeout=120s"],
        timeout=130,
        check=False,
    )
    success = deleted.returncode == 0
    result["cleanup"] = {
        "attempted": True,
        "success": success,
        "stdout": deleted.stdout.strip(),
        "stderr": deleted.stderr.strip(),
    }
    return success


def main() -> int:
    if not VIDEO_FILE.is_file():
        raise FileNotFoundError(f"Video file not found: {VIDEO_FILE}")

    target_name = target_pod_name()
    if target_name == KAFKA_CLI_POD or not pod_uid_and_ready(KAFKA_CLI_POD)[1]:
        raise RuntimeError("Inspection broker must be Ready and distinct from target")

    results_root = Path(RESULTS_DIR)
    run_id = datetime.now().strftime("%Y%m%d_%H%M%S")
    output_dir = results_root / f"kafka_broker_failure_under_load_{run_id}"
    output_dir.mkdir(parents=True, exist_ok=True)

    result: dict[str, Any] = {
        "experiment": "kafka-broker-failure-under-load",
        "run_id": run_id,
        "started_at": now(),
        "api_url": API_URL,
        "broker": target_name,
        "broker_selector": BROKER_SELECTOR,
        "inspection_broker": KAFKA_CLI_POD,
        "chaos_name": CHAOS_NAME,
        "topic": KAFKA_TOPIC,
        "video": str(VIDEO_FILE),
        "settings": {
            "total_jobs": TOTAL_JOBS,
            "jobs_before_failure": JOBS_BEFORE_FAILURE,
            "upload_interval_seconds": UPLOAD_INTERVAL,
            "poll_interval_seconds": POLL_INTERVAL,
            "expected_partitions": KAFKA_PARTITIONS,
            "expected_replicas_per_partition": 3,
        },
        "uploads": [],
        "job_status_observations": [],
        "kafka_observations": [],
        "recovery": {
            "quorum_degraded_observed_at": None,
            "quorum_available_after_injection_at": None,
            "quorum_recovered_at": None,
            "quorum_recovered_elapsed_seconds": None,
            "isr_degraded_observed_at": None,
            "full_isr_observed_after_injection_at": None,
            "full_isr_recovered_at": None,
            "full_isr_recovered_elapsed_seconds": None,
        },
        "broker_recovery": {},
        "cleanup": {},
    }
    accepted_jobs: dict[str, dict[str, Any]] = {}
    start = time.monotonic()
    original_uid, original_ready = pod_uid_and_ready(target_name)
    result["baseline_broker"] = {
        "uid": original_uid,
        "ready": original_ready,
    }
    if not original_uid or not original_ready:
        raise RuntimeError(f"Baseline broker {target_name} is not Ready")

    # Baseline Kafka health snapshot before injecting the fault.
    try:
        baseline = kafka_snapshot()
    except Exception as exc:
        raise RuntimeError(f"Unable to capture baseline Kafka state: {exc}") from exc
    result["baseline_kafka"] = baseline
    if not baseline["quorum"]["available"]:
        raise RuntimeError("Kafka quorum is not healthy before the experiment")
    if not baseline["isr"]["full_isr"]:
        raise RuntimeError("Not all topic partitions have full ISR before the experiment")

    kafka_thread = threading.Thread(
        target=monitor_kafka, args=(result, start), daemon=True,
        name="kafka-monitor",
    )
    jobs_thread = threading.Thread(
        target=poll_job_statuses, args=(result, accepted_jobs, start),
        daemon=True, name="job-status-poller",
    )
    kafka_thread.start()
    jobs_thread.start()

    chaos_apply_attempted = False
    experiment_error: str | None = None

    try:
        with requests.Session() as session:
            # Submit initial jobs before failure injection.
            for index in range(1, JOBS_BEFORE_FAILURE + 1):
                submit_job(session, result, accepted_jobs, index, start, "before_injection")
                if index < JOBS_BEFORE_FAILURE:
                    time.sleep(UPLOAD_INTERVAL)

            if len(accepted_jobs) != JOBS_BEFORE_FAILURE:
                raise RuntimeError("Initial uploads were not all acknowledged")
            if pod_uid_and_ready(target_name) != (original_uid, True):
                raise RuntimeError("Target broker changed before injection")
            manifest = {
                "apiVersion": "chaos-mesh.org/v1alpha1",
                "kind": "PodChaos",
                "metadata": {"name": CHAOS_NAME, "namespace": CHAOS_NAMESPACE},
                "spec": {
                    "action": "pod-kill", "mode": "one",
                    "selector": {
                        "namespaces": [K8S_NAMESPACE],
                        "pods": {K8S_NAMESPACE: [target_name]},
                    },
                },
            }
            result["chaos_manifest"] = manifest
            result["chaos_apply_started_at"] = now()
            chaos_apply_attempted = True
            applied = run_command(["kubectl", "create", "-f", "-"],
                                  input_text=json.dumps(manifest), check=False)
            result["chaos_apply"] = {
                "returncode": applied.returncode,
                "stdout": applied.stdout.strip(),
                "stderr": applied.stderr.strip(),
            }
            if applied.returncode != 0:
                raise RuntimeError(f"Failed to apply Chaos Mesh manifest: {applied.stderr}")

            injected, injection_wait = wait_for_chaos_injected()
            result["chaos_injection_confirmed"] = injected
            result["chaos_injection_confirmed_at"] = now() if injected else None
            result["chaos_injection_wait_seconds"] = injection_wait
            if not injected:
                raise TimeoutError("Chaos Mesh did not confirm AllInjected")

            # All subsequent uploads happen after injection confirmation.
            for index in range(JOBS_BEFORE_FAILURE + 1, TOTAL_JOBS + 1):
                submit_job(session, result, accepted_jobs, index, start, "after_injection")
                if index < TOTAL_JOBS:
                    time.sleep(UPLOAD_INTERVAL)

        broker_replaced = wait_for_broker_replacement(original_uid, result, start)
        result["broker_replacement_detected"] = broker_replaced

        kafka_recovered = broker_replaced and wait_for_kafka_recovery(result, KAFKA_RECOVERY_TIMEOUT)
        result["kafka_recovery_confirmed"] = kafka_recovered
        result["quorum_remained_available"] = (
            result["recovery"]["quorum_degraded_observed_at"] is None
            and result["recovery"]["quorum_available_after_injection_at"] is not None
        )

        jobs_finished = wait_for_jobs(accepted_jobs, JOB_TIMEOUT)
        result["all_jobs_terminal"] = jobs_finished

    except Exception as exc:
        experiment_error = f"{type(exc).__name__}: {exc}"
        result["experiment_error"] = experiment_error
    finally:
        # Keep monitors running through recovery/job completion, then stop them.
        STOP_MONITORS.set()
        kafka_thread.join(timeout=10)
        jobs_thread.join(timeout=10)
        cleanup_success = cleanup_chaos(result) if chaos_apply_attempted else True
        result["cleanup"]["completed_at"] = now()

    with STATE_LOCK:
        job_records = list(accepted_jobs.values())
    result["jobs"] = sorted(job_records, key=lambda x: x["index"])
    result["job_summary"] = {
        "submitted": len(result["uploads"]),
        "accepted": len(job_records),
        "upload_failures": sum(1 for u in result["uploads"] if not u.get("accepted")),
        "completed": sum(1 for j in job_records if j.get("status") == "COMPLETED"),
        "failed": sum(1 for j in job_records if j.get("status") == "FAILED"),
        "non_terminal": sum(1 for j in job_records if j.get("status") not in TERMINAL_STATES),
    }

    all_completed = (
        result["job_summary"]["accepted"] == TOTAL_JOBS
        and result["job_summary"]["completed"] == TOTAL_JOBS
        and result["job_summary"]["failed"] == 0
        and result["job_summary"]["non_terminal"] == 0
    )
    result["result"] = (
        "PASSED"
        if (
            experiment_error is None
            and all_completed
            and result.get("broker_replacement_detected")
            and result.get("kafka_recovery_confirmed")
            and cleanup_success
        )
        else "FAILED"
    )
    result["finished_at"] = now()
    result["duration_seconds"] = elapsed(start)

    output_file = output_dir / "result.json"
    output_file.write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result, indent=2))
    print(f"\nResult written to: {output_file}")
    return 0 if result["result"] == "PASSED" else 1


if __name__ == "__main__":
    raise SystemExit(main())
