# Experimental Results

This directory contains selected experimental evidence for the
Scalable Video Conversion project (5DV192).

The experiments were conducted on December 18–19, 2026,
using a four-VM Kubernetes cluster provisioned with Kubespray.

## Experimental environment

| Component | Configuration |
|---|---|
| Physical hosts | 1 |
| Virtual machines | 4 |
| Control-plane nodes | 1 |
| Worker nodes | 3 |
| Operating system | Debian 13 |
| Kubernetes | v1.36.4 |
| Container runtime | containerd 2.3.5 |
| Kafka brokers | 3 |
| Kafka partitions | 12 |
| Replication factor | 3 |
| Worker autoscaling | KEDA, 1–3 replicas |
| API autoscaling | HPA, 1–3 replicas |
| Monitoring | Prometheus and Grafana |
| Fault injection | Chaos Mesh |
| Load generation | k6 |

## Directory structure

Experiment directories retain their original timestamps to
distinguish individual executions and repeated trials.

| Directory prefix | Experiment |
|---|---|
| smoke | End-to-end functionality |
| ramping | Increasing client load |
| fixed-1worker | Single-worker performance |
| fixed-3worker | Three-worker performance |
| worker-failure | Worker termination and recovery |
| api-failure | REST API failure and recovery |
| kafka-broker-failure | Kafka broker termination |
| kafka-network-partition | Kafka broker network isolation |
| worker-kafka-delay | Injected network latency |
| soak | Four-hour sustained workload |
| regression-fixed | Post-mitigation regression workload |
| think-time | Configurable client think time |

## Evidence

Depending on the experiment, directories contain:

- Grafana dashboard screenshots.
- k6 metric summaries.
- Compact experiment runner results.
- Kafka message reconciliation summaries.
- Upload latency measurements.
- Experiment configuration and timestamps.
- Git commit identifiers.
- Input video SHA-256 checksums.
- Selected video metadata.

Experiment runner result files are reduced extracts of the
original JSON files. Large monitoring observations, raw Kafka
messages, deployment logs and generated videos are excluded.

The complete experimental archive is retained separately.

## Horizontal scalability

| Workers | Completed jobs | Throughput (jobs/min) |
|---|---:|---:|
| 1 | 63 | 17.69 |
| 3 | 136 | 41.69 |

Observed throughput speedup: 2.36x.

## Kafka broker failure

| Configuration | Passed trials | Accepted jobs | Completed acknowledged jobs |
|---|---:|---:|---:|
| Original producer | 1/3 | 58/60 | 58/58 |
| Modified producer | 3/3 | 60/60 | 60/60 |

The modified producer enables idempotent publishing and
introduces a bounded Kafka submission timeout.

Controller leadership varied between experiments.

## Kafka network partition

| Configuration | Passed trials | Accepted | Completed after reconciliation |
|---|---:|---:|---:|
| Original producer, 15 s timeout | 0/1 | 19/20 | 20/20 |
| Modified producer, 15 s timeout | 0/1 | 19/20 | 20/20 |
| Modified producer, 60 s timeout | 3/3 | 60/60 | 60/60 |

The original failed verdicts are preserved. In both 15-second
timeout experiments, the unacknowledged job was subsequently
located and its converted output was independently decoded.

The 60-second experiments represent a separate client timeout
configuration.

## Client think time

| Think time | Completed jobs | Jobs/min | Mean E2E latency |
|---|---:|---:|---:|
| 0 s | 167 | 31.99 | 9.18 s |
| 5 s | 124 | 23.94 | 7.32 s |
| 10 s | 96 | 18.41 | 6.02 s |

All three experiments used five concurrent clients.
All 387 jobs completed successfully.

## Stability testing

The four-hour soak experiment recorded 4,499 timely client
completions and two client timeouts. Both timed-out jobs
were subsequently confirmed as completed and independently
validated.

The post-mitigation regression experiment completed all 355
jobs without client timeouts or failed conversions.

Both experiments retained their strict FAILED verdicts due
to unmet evaluation criteria. See the main project README
for the detailed interpretation.

## Limitations

- All virtual machines share one physical host.
- Performance configurations have limited repetitions.
- Client timeout settings affect observed submission success.
- Selected output validation does not establish the integrity
  of every generated video.
- Permanent storage loss and physical-host failure remain
  outside the experimental coverage.

See the [main README](../README.md) for deployment instructions,
experimental methodology and implementation details.
