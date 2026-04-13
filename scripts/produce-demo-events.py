#!/usr/bin/env python3
"""
S3 Files Demo - Synthetic Kafka Event Producer
===============================================
Publishes synthetic events to the Confluent Cloud Kafka topic so you can
observe the consumer and S3 Files storage behaviour without real source data.

Events come in two size classes that map to the two S3 Files EFS-cache
import thresholds:

  small  ≈   4 KB  (well below the 128 KB limit → cached in EFS)
  large  ≈ 920 KB  (above 128 KB, below 2 MB   → cached under large/ rule)

Usage
-----
  pip install confluent-kafka
  export BOOTSTRAP_SERVERS=pkc-xxxxx.region.aws.confluent.cloud:9092
  export API_KEY=YOUR_CONFLUENT_API_KEY
  export API_SECRET=YOUR_CONFLUENT_API_SECRET
  python scripts/produce-demo-events.py

Optional env variables
----------------------
  KAFKA_TOPIC       default: s3files.demo
  NUM_SMALL         default: 1000  (number of small events to produce)
  NUM_LARGE         default: 1000  (number of large events to produce)
  RATE_LIMIT_MS     default: 100  (ms between messages; set to 0 for max speed)
"""

import json
import logging
import os
import sys
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
logger = logging.getLogger('producer')

# ── configuration ─────────────────────────────────────────────────────────────
BOOTSTRAP_SERVERS = os.environ.get('BOOTSTRAP_SERVERS', '')
API_KEY           = os.environ.get('API_KEY', '')
API_SECRET        = os.environ.get('API_SECRET', '')
KAFKA_TOPIC       = os.environ.get('KAFKA_TOPIC', 's3files.demo')
NUM_SMALL         = int(os.environ.get('NUM_SMALL',     '1000'))
NUM_LARGE         = int(os.environ.get('NUM_LARGE',     '1000'))
RATE_LIMIT_MS     = int(os.environ.get('RATE_LIMIT_MS', '50'))

if not BOOTSTRAP_SERVERS or not API_KEY or not API_SECRET:
    logger.error(
        'Required env vars: BOOTSTRAP_SERVERS, API_KEY, API_SECRET\n'
        '  Example:\n'
        '    export BOOTSTRAP_SERVERS=pkc-xxxxx.region.aws.confluent.cloud:9092\n'
        '    export API_KEY=MY_KEY\n'
        '    export API_SECRET=MY_SECRET',
    )
    sys.exit(1)

producer = Producer({
    'bootstrap.servers': BOOTSTRAP_SERVERS,
    'security.protocol': 'SASL_SSL',
    'sasl.mechanisms':   'PLAIN',
    'sasl.username':     API_KEY,
    'sasl.password':     API_SECRET,
    'compression.type':  'snappy',
})


# ── event factories ───────────────────────────────────────────────────────────

def make_small_event() -> bytes:
    """~4 KB JSON - below the 128 KB EFS cache threshold for small/."""
    return json.dumps({
        'eventId':   uuid.uuid4().hex,
        'timestamp': datetime.now(timezone.utc).isoformat(),
        'eventType': 'transaction',
        'sizeClass': 'small',
        'userId':    f'user_{uuid.uuid4().hex[:8]}',
        'amount':    round(abs(hash(uuid.uuid4().hex)) % 100_000 / 100, 2),
        'currency':  'EUR',
        'metadata':  {'source': 'demo-producer', 'version': '1.0'},
        # Padding keeps the serialised payload comfortably below 128 KB.
        '_pad': 'x' * 3_800,
    }).encode()


def make_large_event() -> bytes:
    """~920 KB JSON - above 128 KB, below 1 MB Kafka limit, below 2 MB EFS cache threshold for large/."""
    return json.dumps({
        'eventId':   uuid.uuid4().hex,
        'timestamp': datetime.now(timezone.utc).isoformat(),
        'eventType': 'enriched_transaction',
        'sizeClass': 'large',
        'userId':    f'user_{uuid.uuid4().hex[:8]}',
        # Simulate a feature vector for an ML enrichment step.
        'features':  [{'name': f'feature_{i}', 'value': round(i * 0.001, 6)}
                      for i in range(500)],
        # Pad to ~920 KB total: above the 128 KB EFS cache threshold so it
        # routes to large/; kept under the 1 MB Confluent default message limit.
        '_pad': 'x' * 900_000,
    }).encode()



# ── delivery callback ─────────────────────────────────────────────────────────

def _on_delivery(err, msg) -> None:
    if err:
        logger.error('Delivery failed: %s', err)
    else:
        logger.info(
            'Delivered  %s/%d  offset=%d  (%d B)',
            msg.topic(), msg.partition(), msg.offset(), len(msg.value()),
        )


# ── produce ───────────────────────────────────────────────────────────────────

logger.info(
    'Producing %d small + %d large events → topic=%s  rate_limit=%d ms',
    NUM_SMALL, NUM_LARGE, KAFKA_TOPIC, RATE_LIMIT_MS,
)

for i in range(NUM_SMALL):
    payload = make_small_event()
    producer.produce(KAFKA_TOPIC, value=payload, callback=_on_delivery)
    producer.poll(0)
    logger.info('Queued small event %d/%d (%d B)', i + 1, NUM_SMALL, len(payload))
    if RATE_LIMIT_MS > 0:
        time.sleep(RATE_LIMIT_MS / 1000.0)

for i in range(NUM_LARGE):
    payload = make_large_event()
    producer.produce(KAFKA_TOPIC, value=payload, callback=_on_delivery)
    producer.poll(0)
    logger.info('Queued large event %d/%d (%d B)', i + 1, NUM_LARGE, len(payload))
    if RATE_LIMIT_MS > 0:
        time.sleep(RATE_LIMIT_MS / 1000.0)

logger.info('Flushing …')
remaining = producer.flush(timeout=60)
if remaining:
    logger.warning('%d message(s) not delivered', remaining)
else:
    logger.info('All messages delivered.')
