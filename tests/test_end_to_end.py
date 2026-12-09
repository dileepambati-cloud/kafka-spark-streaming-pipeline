"""
The whole pipeline against a real broker:

    simulator -> producer -> Kafka (vitals.raw) -> Spark ingest -> readings / dead_letter
                                                     -> windows  -> vitals_1min / vitals_5min
                                                     -> alerts   -> alerts (Delta) + Kafka (vitals.alerts)

Runs in the CI `kafka` job (KAFKA_BOOTSTRAP set, Spark with the Kafka connector).
Each test run uses its own topics, so reruns never see old data.
"""
import json
import os
import uuid
from collections import Counter
from datetime import datetime, timedelta

import pytest

from conftest import make_msg

pytestmark = pytest.mark.kafka

T = datetime(2026, 12, 1, 9, 0)


@pytest.fixture(scope="module")
def env(tmp_path_factory):
    bootstrap = os.getenv("KAFKA_BOOTSTRAP")
    if not bootstrap:
        pytest.skip("KAFKA_BOOTSTRAP not set")
    pytest.importorskip("pyspark")
    from vitals_stream.ingest import Locations
    from vitals_stream.producer import ensure_topics
    from vitals_stream.spark import get_spark

    run = uuid.uuid4().hex[:8]
    topics = {"raw": f"vitals.raw.{run}", "alerts": f"vitals.alerts.{run}"}
    ensure_topics(bootstrap, {topics["raw"]: 3, topics["alerts"]: 1})
    spark = get_spark("vitals-e2e", with_kafka=True,
                      warehouse_dir=str(tmp_path_factory.mktemp("wh")))
    loc = Locations(str(tmp_path_factory.mktemp("e2e")))
    return {"bootstrap": bootstrap, "topics": topics, "spark": spark, "loc": loc}


def produce(env, messages):
    from vitals_stream.producer import make_producer, send
    stats = send(make_producer(env["bootstrap"]), env["topics"]["raw"], messages)
    assert stats.failed == 0
    return stats.delivered


def run_pipeline(env):
    """One availableNow pass of every stage, in order - what `run_stream.py --once` does."""
    from vitals_stream.alerts import start_alerts
    from vitals_stream.ingest import read_kafka, run_until_done, start_ingest
    from vitals_stream.windows import start_windows
    spark, loc = env["spark"], env["loc"]
    run_until_done(start_ingest(read_kafka(spark, env["bootstrap"], env["topics"]["raw"]), loc,
                                available_now=True))
    run_until_done(start_windows(spark, loc, available_now=True)
                   + start_alerts(spark, loc, bootstrap=env["bootstrap"], topic=env["topics"]["alerts"],
                                  available_now=True))


def table(env, name):
    return env["spark"].read.format("delta").load(env["loc"].table(name))


def consume_all(env, topic, expect_at_least, timeout_s=40):
    import time

    from confluent_kafka import Consumer
    c = Consumer({"bootstrap.servers": env["bootstrap"], "group.id": f"e2e-{uuid.uuid4().hex[:6]}",
                  "auto.offset.reset": "earliest"})
    c.subscribe([topic])
    out, deadline, idle = [], time.monotonic() + timeout_s, 0
    while time.monotonic() < deadline:
        m = c.poll(1.0)
        if m is None or m.error():
            idle += 1
            if len(out) >= expect_at_least and idle >= 3:
                break
            continue
        idle = 0
        out.append(json.loads(m.value()))
    c.close()
    return out


@pytest.fixture(scope="module")
def loaded(env):
    """40 simulated minutes for 6 patients (one deteriorating) pushed through Kafka and the pipeline,
    then two readings two hours later so the watermark closes every window."""
    from vitals_stream.simulator import Simulator
    sim = Simulator(patients=6, seed=42, start=T, deteriorating_pct=0)
    sim.ward[2].deteriorating = True
    messages = sim.run(40) + sim.flush()
    produce(env, messages)
    run_pipeline(env)
    for minutes in (120, 121):
        produce(env, [make_msg(f"push-{minutes}", T + timedelta(minutes=minutes), patient="P09999")])
        run_pipeline(env)
    return {"messages": messages, "sick": sim.ward[2].patient_id}


def expected(messages):
    ids, bad = set(), 0
    for _, m in messages:
        try:
            d = json.loads(m)
            float(d["value"])
        except (ValueError, KeyError, TypeError):
            bad += 1
            continue
        ids.add(d["reading_id"])
    return ids, bad


def test_every_kafka_message_lands_once(env, loaded):
    ids, bad = expected(loaded["messages"])
    readings = table(env, "readings").where("patient_id != 'P09999'")
    assert readings.count() == len(ids)
    assert {r.reading_id for r in readings.select("reading_id").collect()} == ids
    assert table(env, "dead_letter").count() == bad


def test_kafka_metadata_kept_and_patients_stay_on_one_partition(env, loaded):
    rows = table(env, "readings").select("patient_id", "kafka_partition", "kafka_offset").collect()
    assert all(r.kafka_partition in (0, 1, 2) and r.kafka_offset is not None for r in rows)
    per_patient = {}
    for r in rows:
        per_patient.setdefault(r.patient_id, set()).add(r.kafka_partition)
    assert all(len(p) == 1 for p in per_patient.values())


def test_windows_cover_every_patient_minute(env, loaded):
    w = table(env, "vitals_1min").where("patient_id != 'P09999'")
    keys = Counter((r.patient_id, r.vital) for r in w.select("patient_id", "vital").collect())
    assert len(keys) == 6 * 5                                  # every patient, every vital
    assert all(40 <= n <= 41 for n in keys.values())           # ~one window per minute
    assert w.where("readings < 3 or readings > 8").count() <= 6 * 5 * 2   # edges only


def test_alerts_only_for_the_sick_patient_and_match_kafka(env, loaded):
    delta_alerts = table(env, "alerts").collect()
    assert delta_alerts
    assert {a.patient_id for a in delta_alerts} == {loaded["sick"]}
    assert "critical" in {a.severity for a in delta_alerts}

    on_topic = consume_all(env, env["topics"]["alerts"], expect_at_least=len(delta_alerts))
    assert {a["alert_id"] for a in on_topic} == {a.alert_id for a in delta_alerts}
    assert all(a["patient_id"] == loaded["sick"] for a in on_topic)


def test_rerun_with_nothing_new_changes_nothing(env, loaded):
    before = {n: table(env, n).count() for n in ("readings", "dead_letter", "vitals_1min", "alerts")}
    run_pipeline(env)
    assert {n: table(env, n).count() for n in before} == before
