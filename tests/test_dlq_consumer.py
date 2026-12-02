"""
tests/test_dlq_consumer.py - Unit tests for the DLQ monitor.

No Kafka broker needed: the consume loop is driven by a fake consumer.
"""

import json
import threading

from confluent_kafka import KafkaError

from consumers.dlq_consumer import consume, parse_dlq_message


# -- parse_dlq_message ------------------------------------------------------

def test_parse_valid_message():
    raw = json.dumps({
        "source_topic": "order-events",
        "failure_reason": "MISSING_ORDER_ID",
        "batch_id": 7,
    }).encode()
    assert parse_dlq_message(raw) == {
        "source_topic": "order-events",
        "failure_reason": "MISSING_ORDER_ID",
        "batch_id": 7,
    }


def test_parse_invalid_json():
    assert parse_dlq_message(b"{not json")["failure_reason"] == "INVALID_JSON"


def test_parse_non_utf8_bytes():
    assert parse_dlq_message(b"\xff\xfe\x00")["failure_reason"] == "INVALID_JSON"


def test_parse_empty_message():
    assert parse_dlq_message(b"")["failure_reason"] == "EMPTY_MESSAGE"
    assert parse_dlq_message(None)["failure_reason"] == "EMPTY_MESSAGE"


def test_parse_non_dict_json():
    assert parse_dlq_message(b"[1, 2, 3]")["failure_reason"] == "INVALID_PAYLOAD_SHAPE"


def test_parse_missing_fields_get_defaults():
    out = parse_dlq_message(b"{}")
    assert out == {
        "source_topic": "unknown",
        "failure_reason": "UNKNOWN",
        "batch_id": None,
    }


# -- consume loop (fake consumer) -------------------------------------------

class FakeError:
    def __init__(self, code):
        self._code = code

    def code(self):
        return self._code

    def __str__(self):
        return f"FakeError({self._code})"


class FakeMessage:
    def __init__(self, value=None, error=None):
        self._value = value
        self._error = error

    def value(self):
        return self._value

    def error(self):
        return self._error


class FakeConsumer:
    """Returns scripted messages, then sets the stop event."""

    def __init__(self, messages, stop):
        self._messages = list(messages)
        self._stop = stop

    def poll(self, timeout=None):
        if self._messages:
            return self._messages.pop(0)
        self._stop.set()
        return None


def _dlq(topic, reason, batch_id=1):
    return FakeMessage(json.dumps({
        "source_topic": topic,
        "failure_reason": reason,
        "batch_id": batch_id,
    }).encode())


def test_consume_counts_by_topic_and_reason():
    stop = threading.Event()
    consumer = FakeConsumer([
        _dlq("order-events", "MISSING_ORDER_ID"),
        _dlq("order-events", "MISSING_ORDER_ID"),
        _dlq("inventory-events", "MISSING_SKU"),
    ], stop)

    counts = consume(consumer, stop, summary_every=2)

    assert counts[("order-events", "MISSING_ORDER_ID")] == 2
    assert counts[("inventory-events", "MISSING_SKU")] == 1


def test_consume_survives_bad_messages_and_errors():
    stop = threading.Event()
    consumer = FakeConsumer([
        FakeMessage(b"{broken"),                                   # unparseable value
        FakeMessage(error=FakeError(KafkaError._PARTITION_EOF)),   # ignored
        FakeMessage(error=FakeError(-1)),                          # real error, logged
        _dlq("payment-events", "MISSING_PAYMENT_ID"),
    ], stop)

    counts = consume(consumer, stop)

    assert counts[("unknown", "INVALID_JSON")] == 1
    assert counts[("payment-events", "MISSING_PAYMENT_ID")] == 1
    assert sum(counts.values()) == 2