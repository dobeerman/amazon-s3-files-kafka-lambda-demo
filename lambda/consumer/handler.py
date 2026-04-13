"""
S3 Files Demo — Consumer Lambda
================================
Invoked by Lambda ESM (self-managed Kafka, BASIC_AUTH / SASL_PLAIN).
The Lambda service polls Confluent Cloud and delivers batches of up to
batchSize records.  This handler just routes each record to the right
prefix on the S3 Files NFS mount and writes it as a JSON file.

Path layout
-----------
  /mnt/events/small/YYYY/MM/DD/HH/evt-<hex>.json  (<  SMALL_SIZE_THRESHOLD bytes)
  /mnt/events/large/YYYY/MM/DD/HH/evt-<hex>.json  (≥ SMALL_SIZE_THRESHOLD bytes)

ESM event shape
---------------
  {
    "records": {
      "{topic}-{partition}": [
        {"value": "<base64>", "offset": N, ...},
        ...
      ]
    }
  }
"""
import base64
import logging
import os
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import boto3

logger = logging.getLogger()
logger.setLevel(logging.INFO)

# ── configuration ──────────────────────────────────────────────────────
MOUNT_PATH      = os.environ.get("MOUNT_PATH", "/mnt/events")
SMALL_PREFIX    = os.environ.get("SMALL_PREFIX", "small/")
LARGE_PREFIX    = os.environ.get("LARGE_PREFIX", "large/")
SMALL_THRESHOLD = int(os.environ.get("SMALL_SIZE_THRESHOLD", str(128 * 1024)))
CW_NAMESPACE    = os.environ.get("CW_NAMESPACE", "S3FilesDemo")

_cw = boto3.client("cloudwatch")


def _write(prefix: str, value: bytes) -> float:
    """Write value to the S3 Files NFS mount. Returns NFS write latency in ms."""
    now      = datetime.now(timezone.utc)
    dir_path = Path(MOUNT_PATH) / prefix / now.strftime("%Y/%m/%d/%H")
    dir_path.mkdir(parents=True, exist_ok=True)
    t0 = time.perf_counter()
    (dir_path / f"evt-{uuid.uuid4().hex}.json").write_bytes(value)
    return (time.perf_counter() - t0) * 1000


def _emit_write_metrics(small_ms: list[float], large_ms: list[float]) -> None:
    """Publish per-size-class NFS write latency and file count to CloudWatch."""
    metric_data = []
    for label, latencies in (("small", small_ms), ("large", large_ms)):
        if not latencies:
            continue
        metric_data.extend([
            {
                "MetricName": "WriteLatencyMs",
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
                "MetricName": "FilesWritten",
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


# ── Lambda handler ───────────────────────────────────────────────────────

def handler(event: dict, context):  # noqa: ARG001
    small_ms: list[float] = []
    large_ms: list[float] = []

    for partition_records in event.get("records", {}).values():
        for rec in partition_records:
            value = base64.b64decode(rec["value"])
            if len(value) < SMALL_THRESHOLD:
                small_ms.append(_write(SMALL_PREFIX, value))
            else:
                large_ms.append(_write(LARGE_PREFIX, value))

    _emit_write_metrics(small_ms, large_ms)

    small, large = len(small_ms), len(large_ms)
    avg_s = sum(small_ms) / small if small else 0.0
    avg_l = sum(large_ms) / large if large else 0.0
    logger.info(
        "Written %d small (avg %.1f ms NFS), %d large (avg %.1f ms NFS)",
        small, avg_s, large, avg_l,
    )
    return {
        "written_small":      small,
        "written_large":      large,
        "avg_write_ms_small": round(avg_s, 2),
        "avg_write_ms_large": round(avg_l, 2),
    }
