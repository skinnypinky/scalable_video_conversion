import json
import re
import subprocess
import time
from datetime import datetime
from pathlib import Path

from tests.config import (
    API_URL,
    K8S_NAMESPACE,
    CHAOS_NAMESPACE,
    KAFKA_TOPIC,
    KAFKA_PARTITIONS,
    RESULTS_DIR,
)

NAMESPACE = K8S_NAMESPACE
CHAOS_NAMESPACE = CHAOS_NAMESPACE
CHAOS_NAME = "kafka-broker-kill"
BROKER = "kafka-broker-1"
TOPIC = KAFKA_TOPIC

PARTITION_COUNT = KAFKA_PARTITIONS
EXPECTED_ISR = 3

POLL_INTERVAL = 0.2
BROKER_TIMEOUT = 180
ISR_TIMEOUT = 180

MANIFEST = Path("tests/chaos/manifests/kafka-broker-kill.yaml")
RESULTS_ROOT = Path("tests/chaos/results")

observations = []

def kubectl(args, timeout=30):
    """Run kubectl and return its stdout."""
    result = subprocess.run(
        ["kubectl", *args],
        capture_output=True,
        text=True,
        timeout=timeout,
    )

    if result.returncode != 0:
        raise RuntimeError(
            f"Command failed: kubectl {' '.join(args)}\n"
            f"{result.stderr}"
        )

    return result.stdout


def save_command(results_dir, filename, args):
    """Run kubectl and save stdout/stderr for later analysis."""
    result = subprocess.run(
        ["kubectl", *args],
        capture_output=True,
        text=True,
        timeout=60,
    )

    (results_dir / f"{filename}.txt").write_text(
        result.stdout + "\n--- STDERR ---\n" + result.stderr
    )

    return result


def get_pod():
    output = kubectl([
        "get", "pod", BROKER,
        "-n", NAMESPACE,
        "-o", "json",
    ])
    return json.loads(output)


def pod_ready(pod):
    return any(
        condition.get("type") == "Ready"
        and condition.get("status") == "True"
        for condition in pod.get("status", {}).get("conditions", [])
    )


def get_chaos_resource():
    result = subprocess.run(
        [
            "kubectl", "get", "podchaos", CHAOS_NAME,
            "-n", CHAOS_NAMESPACE,
            "-o", "json",
        ],
        capture_output=True,
        text=True,
    )

    if result.returncode != 0:
        return None

    return json.loads(result.stdout)


def chaos_injected():
    resource = get_chaos_resource()
    if not resource:
        return False

    conditions = resource.get("status", {}).get("conditions", [])
    return any(
        c.get("type") == "AllInjected" and c.get("status") == "True"
        for c in conditions
    )


def describe_quorum():
    return kubectl([
        "exec", "-n", NAMESPACE, "kafka-broker-0", "--",
        "/opt/kafka/bin/kafka-metadata-quorum.sh",
        "--bootstrap-server", "kafka:9092",
        "describe", "--status",
    ])


def describe_topic():
    return kubectl([
        "exec", "-n", NAMESPACE, "kafka-broker-0", "--",
        "/opt/kafka/bin/kafka-topics.sh",
        "--bootstrap-server", "kafka:9092",
        "--describe", "--topic", TOPIC,
    ])


def topic_health(topic_output):
    """Return partition health details from kafka-topics output."""
    partitions = {}

    pattern = re.compile(
        r"Partition:\s*(\d+)\s+"
        r"Leader:\s*(-?\d+).*?"
        r"Isr:\s*([0-9,]*)"
    )

    for line in topic_output.splitlines():
        match = pattern.search(line)
        if not match:
            continue

        partition = int(match.group(1))
        leader = int(match.group(2))
        isr = [
            item for item in match.group(3).split(",") if item
        ]

        partitions[partition] = {
            "leader": leader,
            "isr_count": len(isr),
            "isr": isr,
        }

    healthy = (
        len(partitions) == PARTITION_COUNT
        and all(
            p["leader"] >= 0
            and p["isr_count"] == EXPECTED_ISR
            for p in partitions.values()
        )
    )

    return healthy, partitions


def wait_for_chaos_injection(timeout=60):
    deadline = time.monotonic() + timeout

    while time.monotonic() < deadline:
        if chaos_injected():
            return

        time.sleep(POLL_INTERVAL)

    raise TimeoutError("Chaos Mesh did not report AllInjected=True")

def record_observation(pod=None, error=None):
    observations.append({
        "timestamp": datetime.now().astimezone().isoformat(),
        "monotonic": time.monotonic(),
        "uid": pod["metadata"].get("uid") if pod else None,
        "ready": pod_ready(pod) if pod else False,
        "phase": pod["status"].get("phase") if pod else None,
        "error": error,
    })

def wait_for_broker_replacement(original_uid):
    deadline = time.monotonic() + BROKER_TIMEOUT
    unavailable_observed_at = None

    while time.monotonic() < deadline:
        try:
            pod = get_pod()
            uid = pod["metadata"]["uid"]
            ready = pod_ready(pod)

            record_observation(pod)

            if uid != original_uid and ready:
                return {
                    "uid": uid,
                    "ready": True,
                    "unavailable_observed_at": unavailable_observed_at,
                }

            if not ready and unavailable_observed_at is None:
                unavailable_observed_at = time.monotonic()

        except (RuntimeError, KeyError) as exc:
            record_observation(error=str(exc))

            if unavailable_observed_at is None:
                unavailable_observed_at = time.monotonic()

        time.sleep(POLL_INTERVAL)

    raise TimeoutError(
        f"{BROKER} was not replaced and Ready within {BROKER_TIMEOUT}s"
    )


def wait_for_full_isr():
    deadline = time.monotonic() + ISR_TIMEOUT
    last_partitions = {}

    while time.monotonic() < deadline:
        try:
            output = describe_topic()
            healthy, last_partitions = topic_health(output)

            if healthy:
                return last_partitions
        except RuntimeError:
            pass

        time.sleep(POLL_INTERVAL)

    raise TimeoutError(
        f"Topic {TOPIC} did not return to "
        f"{EXPECTED_ISR} ISR members on all partitions. "
        f"Last observed state: {last_partitions}"
    )


def main():
    timestamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    results_dir = RESULTS_ROOT / f"{timestamp}-kafka-broker-failure"
    results_dir.mkdir(parents=True, exist_ok=False)

    summary = {
        "experiment": "kafka-broker-failure",
        "broker": BROKER,
        "topic": TOPIC,
        "started_at": datetime.now().astimezone().isoformat(),
        "result": "RUNNING",
    }

    chaos_applied = False

    try:
        if not MANIFEST.exists():
            raise FileNotFoundError(f"Manifest not found: {MANIFEST}")

        if get_chaos_resource():
            raise RuntimeError(
                f"{CHAOS_NAME} already exists. "
                "Inspect and clean it up before starting another run."
            )

        # Capture baseline state.
        baseline_pod = get_pod()
        original_uid = baseline_pod["metadata"]["uid"]

        if not pod_ready(baseline_pod):
            raise RuntimeError(f"{BROKER} is not Ready at baseline")

        save_command(results_dir, "baseline-pods", [
            "get", "pods", "-n", NAMESPACE, "-o", "wide",
        ])

        save_command(results_dir, "baseline-statefulset", [
            "get", "statefulset", "kafka-broker",
            "-n", NAMESPACE, "-o", "yaml",
        ])

        baseline_quorum = describe_quorum()
        baseline_topic = describe_topic()

        (results_dir / "baseline-quorum.txt").write_text(baseline_quorum)
        (results_dir / "baseline-topic.txt").write_text(baseline_topic)

        healthy, baseline_partitions = topic_health(baseline_topic)
        if not healthy:
            raise RuntimeError(
                "Kafka topic is not fully healthy at baseline: "
                f"{baseline_partitions}"
            )

        summary["baseline"] = {
            "broker_uid": original_uid,
            "partitions": baseline_partitions,
            "all_partitions_have_three_isr": True,
        }

        # Inject broker failure.
        injection_started = time.monotonic()
        summary["injection_started_at"] = (
            datetime.now().astimezone().isoformat()
        )

        kubectl([
            "apply", "-f", str(MANIFEST),
        ])
        chaos_applied = True

        wait_for_chaos_injection()
        summary["chaos_mesh_all_injected"] = True

        # Wait for the StatefulSet to create a replacement.
        replacement = wait_for_broker_replacement(original_uid)
        broker_ready_at = time.monotonic()

        summary["replacement"] = {
            "pod_uid": replacement["uid"],
            "ready": replacement["ready"],
            "seconds_from_injection_to_ready": round(
                broker_ready_at - injection_started, 2
            ),
        }

        if replacement["unavailable_observed_at"] is not None:
            summary["replacement"]["observed_unavailable_seconds"] = round(
                broker_ready_at - replacement["unavailable_observed_at"], 2
            )
        else:
            summary["replacement"][
                "observed_unavailable_seconds"
            ] = None

        # Wait until Kafka replication has fully recovered.
        isr_wait_started = time.monotonic()
        final_partitions = wait_for_full_isr()

        summary["kafka_recovery"] = {
            "all_partitions_have_three_isr": True,
            "partitions": final_partitions,
            "seconds_from_broker_ready_to_full_isr": round(
                time.monotonic() - isr_wait_started, 2
            ),
            "seconds_from_injection_to_full_isr": round(
                time.monotonic() - injection_started, 2
            ),
        }

        summary["result"] = "PASSED"

    except Exception as exc:
        summary["result"] = "FAILED"
        summary["error"] = str(exc)

    finally:
        # Capture final state before removing the Chaos Mesh object.
        for filename, args in [
            ("final-pods", [
                "get", "pods", "-n", NAMESPACE, "-o", "wide",
            ]),
            ("final-statefulset", [
                "get", "statefulset", "kafka-broker",
                "-n", NAMESPACE, "-o", "yaml",
            ]),
            ("final-events", [
                "get", "events", "-n", NAMESPACE,
                "--sort-by=.lastTimestamp",
            ]),
        ]:
            try:
                save_command(results_dir, filename, args)
            except Exception as exc:
                summary[f"{filename}_error"] = str(exc)

        try:
            (results_dir / "final-quorum.txt").write_text(
                describe_quorum()
            )
            (results_dir / "final-topic.txt").write_text(
                describe_topic()
            )
        except Exception as exc:
            summary["final_kafka_snapshot_error"] = str(exc)

        if chaos_applied:
            cleanup = subprocess.run(
                [
                    "kubectl", "delete", "podchaos", CHAOS_NAME,
                    "-n", CHAOS_NAMESPACE,
                    "--wait=true", "--timeout=120s",
                ],
                capture_output=True,
                text=True,
                timeout=130,
            )

            (results_dir / "cleanup.txt").write_text(
                cleanup.stdout + cleanup.stderr
            )

            if cleanup.returncode != 0:
                summary["cleanup_warning"] = cleanup.stderr

        summary["finished_at"] = datetime.now().astimezone().isoformat()

        (results_dir / "result.json").write_text(
            json.dumps(summary, indent=2)
        )

        with open(results_dir / "pod_observations.json", "w") as f:
            json.dump(observations, f, indent=2)

        print(json.dumps(summary, indent=2))
        print(f"\nResults saved in: {results_dir}")


if __name__ == "__main__":
    main()