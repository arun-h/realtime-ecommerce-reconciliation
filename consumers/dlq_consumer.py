"""
consumers/dlq_consumer.py - Real-time DLQ monitor (read-only)

ROLE
Reads the Kafka `dead-letter-events` topic and logs each rejected event
as structured JSON, plus a running summary of the most common failure
reasons. Use it to watch validation failures live (`make dlq`).

SINGLE WRITE OWNERSHIP
This consumer does NOT touch PostgreSQL. The Spark job
(spark/sinks.py: write_dlq_to_postgres) is the only writer of the
`dead_letter_events` table. It writes the full record to PostgreSQL first,
then publishes a small summary to this Kafka topic on a best-effort basis.
Writing to PostgreSQL from here as well would create duplicate rows.

MESSAGE SHAPE (published by spark/sinks.py: _publish_dlq_to_kafka)
    {"source_topic": "...", "failure_reason": "...", "batch_id": 12}
"""

import json
import logging
import os
import signal
import threading
from collections import Counter

from confluent_kafka import Consumer, KafkaError
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("dlq_consumer")

DLQ_TOPIC = "dead-letter-events"
GROUP_ID = "dlq-monitor-group"


def parse_dlq_message(raw):
    """
    Turn one raw Kafka message value into a small summary dict.

    Never raises: a bad message becomes a summary with a descriptive
    failure_reason, so one malformed DLQ message cannot stop the monitor.
    """
    unknown = {"source_topic": "unknown", "batch_id": None}

    if not raw:
        return {**unknown, "failure_reason": "EMPTY_MESSAGE"}

    try:
        data = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return {**unknown, "failure_reason": "INVALID_JSON"}

    if not isinstance(data, dict):
        return {**unknown, "failure_reason": "INVALID_PAYLOAD_SHAPE"}

    return {
        "source_topic": data.get("source_topic", "unknown"),
        "failure_reason": data.get("failure_reason", "UNKNOWN"),
        "batch_id": data.get("batch_id"),
    }


def _top_reasons(counts, limit=5):
    return [
        {"source_topic": topic, "failure_reason": reason, "count": n}
        for (topic, reason), n in counts.most_common(limit)
    ]


def consume(consumer, stop, summary_every=10):
    """
    Poll `consumer` until `stop` (a threading.Event) is set.
    Returns a Counter keyed by (source_topic, failure_reason).
    """
    counts = Counter()
    processed = 0
    errors = 0

    while not stop.is_set():
        msg = consumer.poll(timeout=1.0)
        if msg is None:
            continue

        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue  # caught up with the partition, not a failure
            logger.error(json.dumps({
                "event": "dlq_consumer_error",
                "error": str(msg.error()),
            }))
            errors += 1
            continue

        summary = parse_dlq_message(msg.value())
        counts[(summary["source_topic"], summary["failure_reason"])] += 1
        processed += 1

        logger.info(json.dumps({"event": "dlq_event_received", **summary}))

        if processed % summary_every == 0:
            logger.info(json.dumps({
                "event": "dlq_summary",
                "processed": processed,
                "errors": errors,
                "top_reasons": _top_reasons(counts),
            }))

    logger.info(json.dumps({
        "event": "dlq_consumer_stopped",
        "processed": processed,
        "errors": errors,
        "top_reasons": _top_reasons(counts),
    }))
    return counts


def run_dlq_consumer():
    consumer = Consumer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        "group.id": GROUP_ID,
        # Monitoring only: show new failures, do not replay topic history.
        "auto.offset.reset": "latest",
        "enable.auto.commit": True,
    })
    consumer.subscribe([DLQ_TOPIC])

    stop = threading.Event()

    def handle_shutdown(signum, frame):
        logger.info("Shutdown signal received, stopping...")
        stop.set()

    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)

    logger.info(json.dumps({
        "event": "dlq_consumer_started",
        "topic": DLQ_TOPIC,
        "group_id": GROUP_ID,
        "mode": "monitor-only (no database writes)",
    }))

    try:
        consume(consumer, stop)
    finally:
        consumer.close()


if __name__ == "__main__":
    run_dlq_consumer()
