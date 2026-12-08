import json

import pytest

from vitals_stream.producer import DeliveryStats, send, stream
from vitals_stream.simulator import Problems, Simulator


class FakeProducer:
    """Stands in for confluent_kafka.Producer: records messages, fires delivery callbacks."""

    def __init__(self, fail_every=0, buffer_errors=0):
        self.sent = []
        self.pending = []
        self.fail_every = fail_every
        self.buffer_errors = buffer_errors
        self.flushed = 0

    def produce(self, topic, key, value, on_delivery):
        if self.buffer_errors:
            self.buffer_errors -= 1
            raise BufferError("queue full")
        self.sent.append((topic, key, value))
        failed = self.fail_every and len(self.sent) % self.fail_every == 0
        self.pending.append((on_delivery, "broker down" if failed else None))

    def poll(self, timeout=0):
        for cb, err in self.pending:
            cb(err, None)
        self.pending = []

    def flush(self, timeout=None):
        self.flushed += 1
        self.poll()


def test_send_keys_and_counts():
    p = FakeProducer()
    stats = send(p, "vitals.raw", [("P00001", "a"), ("P00002", "b")])
    assert [(t, k) for t, k, _ in p.sent] == [("vitals.raw", "P00001"), ("vitals.raw", "P00002")]
    assert stats.delivered == 2 and stats.failed == 0 and p.flushed == 1


def test_send_retries_when_local_queue_is_full():
    p = FakeProducer(buffer_errors=3)
    stats = send(p, "t", [("k", "v")])
    assert len(p.sent) == 1 and stats.delivered == 1


def test_failures_are_counted_not_raised():
    p = FakeProducer(fail_every=2)
    stats = send(p, "t", [(str(i), "v") for i in range(10)])
    assert stats.delivered == 5 and stats.failed == 5
    assert stats.errors and "broker down" in stats.errors[0]


def test_stream_sends_everything_including_late_flush():
    sim = Simulator(patients=5, problems=Problems(late_pct=10, duplicate_pct=0, bad_pct=0))
    expected = Simulator(patients=5, problems=Problems(late_pct=10, duplicate_pct=0, bad_pct=0))
    total = len(expected.run(3)) + len(expected.flush())

    p = FakeProducer()
    ticks = []
    stats = stream(sim, p, "vitals.raw", minutes=3, on_tick=lambda n, t, size, s: ticks.append(n))
    assert stats.delivered == total == len(p.sent)
    assert ticks == list(range(1, 13))
    for _, key, value in p.sent:
        assert json.loads(value)["patient_id"] == key


def test_delivery_stats_keeps_only_a_few_errors():
    s = DeliveryStats()
    for _ in range(50):
        s.callback("boom", None)
    assert s.failed == 50 and len(s.errors) == 10


def test_dry_run_cli(capsys):
    from produce import main
    main(["--dry-run", "--minutes", "0.5", "--patients", "2", "--bad-pct", "0"])
    lines = capsys.readouterr().out.strip().splitlines()
    assert len(lines) >= 2 * 5 * 2
    assert all(json.loads(line)["vital"] for line in lines)


@pytest.mark.kafka
def test_round_trip_through_kafka():
    """Runs only when a broker is available (CI service container or docker compose)."""
    import os
    import time
    import uuid
    bootstrap = os.getenv("KAFKA_BOOTSTRAP")
    if not bootstrap:
        pytest.skip("KAFKA_BOOTSTRAP not set")
    from confluent_kafka import Consumer

    from vitals_stream.producer import ensure_topics, make_producer
    topic = f"vitals.test.{uuid.uuid4().hex[:8]}"
    ensure_topics(bootstrap, {topic: 3})
    sim = Simulator(patients=3, problems=Problems(late_pct=0, duplicate_pct=0, bad_pct=0))
    stats = stream(sim, make_producer(bootstrap), topic, minutes=1)
    assert stats.failed == 0

    c = Consumer({"bootstrap.servers": bootstrap, "group.id": topic, "auto.offset.reset": "earliest"})
    c.subscribe([topic])
    got, partitions = [], {}
    deadline = time.monotonic() + 30          # the first polls return nothing while the group joins
    while len(got) < stats.delivered and time.monotonic() < deadline:
        m = c.poll(1.0)
        if m is None or m.error():
            continue
        got.append(json.loads(m.value()))
        partitions.setdefault(m.key().decode(), set()).add(m.partition())
    c.close()
    assert len(got) == stats.delivered
    assert all(len(p) == 1 for p in partitions.values())      # one patient -> one partition


def test_alert_line_format():
    from watch_alerts import fmt
    line = fmt({"severity": "critical", "event_time": "2026-12-01 09:14:30", "patient_id": "P00004",
                "unit": "TELEMETRY", "vital": "spo2", "value": "88.0", "direction": "low",
                "threshold": "90.0"})
    assert line == "!! 2026-12-01 09:14:30  P00004 (TELEMETRY)  spo2 88.0  below 90.0  [critical]"
