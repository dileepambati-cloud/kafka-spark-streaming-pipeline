"""
Kafka side of the simulator.

Messages are keyed by patient_id, so every reading for a patient goes to the same
partition. The producer is idempotent with acks=all: a broker retry can't write the
same message twice. (Device-side resends are a different thing - those are real
duplicates in the feed and the streaming job removes them by reading_id.)
"""
import time

DEFAULT_TOPICS = {"vitals.raw": 3, "vitals.alerts": 1}


def make_producer(bootstrap: str):
    from confluent_kafka import Producer
    return Producer({
        "bootstrap.servers": bootstrap,
        "enable.idempotence": True,
        "acks": "all",
        "linger.ms": 20,
        "compression.type": "lz4",
        "client.id": "vitals-simulator",
    })


def ensure_topics(bootstrap: str, topics=None, timeout=15):
    """Create topics that don't exist yet. Returns the names it created."""
    from confluent_kafka.admin import AdminClient, NewTopic
    topics = topics or DEFAULT_TOPICS
    admin = AdminClient({"bootstrap.servers": bootstrap})
    existing = set(admin.list_topics(timeout=timeout).topics)
    new = [NewTopic(name, num_partitions=parts, replication_factor=1)
           for name, parts in topics.items() if name not in existing]
    if not new:
        return []
    for fut in admin.create_topics(new).values():
        fut.result(timeout)
    return [t.topic for t in new]


class DeliveryStats:
    def __init__(self):
        self.delivered = 0
        self.failed = 0
        self.errors = []

    def callback(self, err, msg):
        if err is None:
            self.delivered += 1
        else:
            self.failed += 1
            if len(self.errors) < 10:
                self.errors.append(str(err))


def send(producer, topic: str, messages, stats: DeliveryStats = None) -> DeliveryStats:
    """Send [(key, value)] to `topic`. Works with anything that has produce/poll/flush."""
    stats = stats or DeliveryStats()
    for i, (key, value) in enumerate(messages, 1):
        while True:
            try:
                producer.produce(topic, key=key, value=value, on_delivery=stats.callback)
                break
            except BufferError:                 # local queue full - let it drain and retry
                producer.poll(0.5)
        if i % 500 == 0:
            producer.poll(0)
    producer.flush(30)
    return stats


def stream(sim, producer, topic, minutes, realtime=False, speed=1.0, on_tick=None):
    """Push the simulator through Kafka tick by tick. realtime=True sleeps between ticks."""
    stats = DeliveryStats()
    ticks = int(minutes * 60 / sim.interval_s)
    for n in range(ticks):
        batch = sim.tick()
        send(producer, topic, batch, stats)
        if on_tick:
            on_tick(n + 1, ticks, len(batch), stats)
        if realtime:
            time.sleep(sim.interval_s / speed)
    send(producer, topic, sim.flush(), stats)
    return stats
