"""
S3 Files Demo — Replayer Lambda
================================
Invoked on-demand. Walks the S3 Files NFS mount under SOURCE_PREFIX, reads
every event file, and re-publishes the events to a Kafka replay topic.

Invoke with:
  aws lambda invoke --function-name <ReplayerFnArn> \\
    --payload '{"source_prefix": "small/2026/04/12/", "dry_run": false}' \\
    response.json

Run twice against the same prefix to observe cold vs warm EFS read latency:
  First  run → EFS lazily fetches from S3 (tens–hundreds of ms per file).
  Second run → Files in EFS high-performance cache (sub-millisecond reads).

Payload
-------
  source_prefix  (str, optional)  - relative path inside the mount to replay.
                                    Omit or set "" to replay everything.
  dry_run        (bool, optional) - default true; set false to publish to Kafka.

File formats recognised
-----------------------
  evt-<hex>.json               - single JSON event
  batch-<hex>-<N>events.ndjson - N newline-delimited JSON events
"""
import json
import logging
import os
import time
from pathlib import Path

import boto3
from confluent_kafka import Producer, KafkaException

logger = logging.getLogger()
logger.setLevel(logging.INFO)

# ── configuration ──────────────────────────────────────────────────────────
CONFLUENT_SECRET_ARN = os.environ["CONFLUENT_SECRET_ARN"]
MOUNT_PATH           = os.environ.get("MOUNT_PATH", "/mnt/events")
REPLAY_TOPIC         = os.environ["REPLAY_TOPIC"]
CW_NAMESPACE         = os.environ.get("CW_NAMESPACE", "S3FilesDemo")

_cw          = boto3.client("cloudwatch")
_credentials: dict | None = None


def _get_credentials() -> dict:
    global _credentials
    if _credentials is None:
        raw = boto3.client("secretsmanager").get_secret_value(
            SecretId=CONFLUENT_SECRET_ARN
        )["SecretString"]
        _credentials = json.loads(raw)

    if not _credentials:
        raise ValueError("Confluent credentials not found in secret: %s", CONFLUENT_SECRET_ARN)

    return _credentials


def _make_producer(creds: dict) -> Producer:
    return Producer(
        {
            "bootstrap.servers": creds["endpoint"],
            "security.protocol": "SASL_SSL",
            "sasl.mechanisms":   "PLAIN",
            "sasl.username":     creds["api_key"],
            "sasl.password":     creds["api_secret"],
        }
    )


# ── metrics ───────────────────────────────────────────────────────────────


def _emit_read_metrics(ms_by_class: dict[str, list[float]]) -> None:
    """Publish per-size-class NFS read latency and file count to CloudWatch."""
    metric_data = []
    for label, latencies in ms_by_class.items():
        if not latencies:
            continue
        metric_data.extend([
            {
                "MetricName": "ReadLatencyMs",
                "Dimensions": [{"Name": "SizeClass", "Value": label}],
                "StatisticValues": {
                    "SampleCount": float(len(latencies)),
                    "Sum":         sum(latencies),
                    "Minimum":     min(latencies),
                    "Maximum":     max(latencies),
                },
                "Unit": "Milliseconds",
            },
            {
                "MetricName": "FilesRead",
                "Dimensions": [{"Name": "SizeClass", "Value": label}],
                "Value":      float(len(latencies)),
                "Unit":       "Count",
            },
        ])
    if metric_data:
        try:
            _cw.put_metric_data(Namespace=CW_NAMESPACE, MetricData=metric_data)
        except Exception as exc:
            logger.warning("CloudWatch PutMetricData failed: %s", exc)


# ── Lambda handler ─────────────────────────────────────────────────────────

def handler(event: dict, context):  # noqa: ARG001
    source_prefix = event.get("source_prefix", "")
    dry_run       = event.get("dry_run", True)

    root = Path(MOUNT_PATH)
    if source_prefix:
        root = root / source_prefix

    producer = None if dry_run else _make_producer(_get_credentials())

    published = errors = files_read = 0
    ms_by_class: dict[str, list[float]] = {}

    for fpath in sorted(root.rglob("*")):
        if not fpath.is_file():
            continue

        suffix = fpath.suffix.lower()
        if suffix not in (".json", ".ndjson"):
            continue

        # Determine size class from path (e.g. /mnt/events/small/… → "small").
        try:
            size_class = fpath.relative_to(MOUNT_PATH).parts[0]
        except (ValueError, IndexError):
            size_class = "unknown"

        t0      = time.monotonic()
        data    = fpath.read_bytes()
        read_ms = (time.monotonic() - t0) * 1000
        ms_by_class.setdefault(size_class, []).append(read_ms)
        files_read += 1

        logger.info(
            "Read %s (%d B) in %.1f ms [%s]", fpath.name, len(data), read_ms, size_class,
        )

        events_to_publish: list[bytes] = (
            [line for line in data.split(b"\n") if line.strip()]
            if suffix == ".ndjson"
            else [data]
        )

        if producer:
            for evt in events_to_publish:
                try:
                    producer.produce(REPLAY_TOPIC, value=evt)
                    published += 1
                except KafkaException as exc:
                    logger.error("Produce error for %s: %s", fpath.name, exc)
                    errors += 1
            producer.poll(0)  # trigger delivery callbacks

    if producer:
        producer.flush()

    _emit_read_metrics(ms_by_class)

    all_ms      = [ms for lst in ms_by_class.values() for ms in lst]
    avg_read_ms = sum(all_ms) / len(all_ms) if all_ms else 0.0
    avg_by_class = {
        cls: round(sum(ms) / len(ms), 2)
        for cls, ms in ms_by_class.items() if ms
    }
    logger.info(
        "Replayed %d events from %d files (avg read %.1f ms), %d errors",
        published, files_read, avg_read_ms, errors,
    )
    return {
        "files_read":        files_read,
        "published":         published,
        "errors":            errors,
        "avg_read_ms":       round(avg_read_ms, 2),
        "avg_read_ms_small": avg_by_class.get("small", 0.0),
        "avg_read_ms_large": avg_by_class.get("large", 0.0),
        "dry_run":           dry_run,
    }
