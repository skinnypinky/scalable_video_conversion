import os

# REST API configuration
API_URL = (
    os.getenv("API_URL")
    or os.getenv("BASE_URL")
    or "http://localhost:8001"
).rstrip("/")

# Kubernetes configuration
K8S_NAMESPACE = "video-conversion"
CHAOS_NAMESPACE = "chaos-mesh"

# Kafka configuration
KAFKA_TOPIC = "video-jobs"
KAFKA_BROKERS = 3
KAFKA_PARTITIONS = 12

# Test configuration
VIDEO_DIR = "tests/videos"
RESULTS_DIR = "tests/chaos/results"
