from datetime import datetime, timedelta

import pytest

from conftest import make_msg

pytest.importorskip("pyspark")
pytest.importorskip("delta")

T = datetime(2026, 12, 1, 9, 0)


@pytest.fixture
def pipeline(spark, tmp_path):
    """feed(messages, hook=None): land a file, run ingest then alerts once (availableNow)."""
    from vitals_stream.alerts import start_alerts
    from vitals_stream.ingest import Locations, read_files, run_until_done, start_ingest
    landing = tmp_path / "landing"
    landing.mkdir()
    loc = Locations(str(tmp_path / "out"))
    n = {"files": 0}

    def feed(messages, hook=None):
        if messages:
            n["files"] += 1
            (landing / f"batch_{n['files']:03d}.jsonl").write_text("\n".join(m for _, m in messages) + "\n")
        run_until_done(start_ingest(read_files(spark, str(landing)), loc, available_now=True))
        run_until_done(start_alerts(spark, loc, available_now=True, after_delta_write=hook))

    def alerts():
        return spark.read.format("delta").load(loc.table("alerts"))

    return feed, alerts


def series(vital, values, patient="P00001", start=T, every_s=15, prefix=None):
    prefix = prefix or f"{patient}-{vital}"
    return [make_msg(f"{prefix}-{i}", start + timedelta(seconds=i * every_s), value=v, vital=vital,
                     patient=patient) for i, v in enumerate(values)]


@pytest.mark.parametrize("vital,value,severity,direction", [
    ("heart_rate", 135, "critical", "high"),
    ("heart_rate", 115, "warning", "high"),
    ("heart_rate", 80, None, None),
    ("heart_rate", 38, "critical", "low"),
    ("spo2", 88, "critical", "low"),
    ("spo2", 92, "warning", "low"),
    ("spo2", 97, None, None),
    ("resp_rate", 30, "critical", "high"),
    ("systolic_bp", 80, "critical", "low"),
    ("systolic_bp", 185, "warning", "high"),
    ("temp_c", 38.6, "warning", "high"),
    ("temp_c", 37.0, None, None),
])
def test_classify(spark, vital, value, severity, direction):
    from vitals_stream.alerts import classify
    df = spark.createDataFrame([(vital, float(value))], "vital string, value double")
    row = classify(df).first()
    assert (row.severity, row.direction) == (severity, direction)


def test_thresholds_are_strict(spark):
    from vitals_stream.alerts import classify
    df = spark.createDataFrame([("heart_rate", 130.0), ("spo2", 90.0)], "vital string, value double")
    # exactly at a critical line is still only a warning
    assert [r.severity for r in classify(df).collect()] == ["warning", "warning"]


def test_one_alert_per_bucket_not_a_storm(pipeline):
    feed, alerts = pipeline
    feed(series("heart_rate", [140] * 40))              # 10 minutes of the same critical reading
    rows = alerts().collect()
    assert len(rows) == 2                               # 09:00 and 09:05 buckets
    assert {r.bucket_start for r in rows} == {T, T + timedelta(minutes=5)}
    assert all(r.severity == "critical" and r.value == 140 for r in rows)


def test_escalation_raises_a_new_alert_in_the_same_bucket(pipeline):
    feed, alerts = pipeline
    feed(series("spo2", [92, 92, 91, 89, 88, 88]))      # warning, then critical within 90 s
    rows = sorted(alerts().collect(), key=lambda r: r.event_time)
    assert [r.severity for r in rows] == ["warning", "critical"]


def test_normal_readings_raise_nothing(pipeline):
    feed, alerts = pipeline
    feed(series("heart_rate", [72, 75, 80, 88, 95, 101]) + series("spo2", [98, 97, 96, 95, 96, 97]))
    assert alerts().count() == 0


def test_alert_id_is_deterministic(pipeline):
    import hashlib
    feed, alerts = pipeline
    feed(series("heart_rate", [150]))
    r = alerts().first()
    expected = hashlib.sha256(f"P00001|heart_rate|critical|{T:%Y-%m-%d %H:%M:%S}".encode()).hexdigest()
    assert r.alert_id == expected


def test_deteriorating_patient_alerts_stable_ones_dont(pipeline):
    from vitals_stream.simulator import Problems, Simulator
    feed, alerts = pipeline
    sim = Simulator(patients=8, seed=21, start=T, deteriorating_pct=0, problems=Problems(bad_pct=0))
    sim.ward[3].deteriorating = True                    # exactly one sick patient
    feed(sim.run(40) + sim.flush())
    rows = alerts().collect()
    assert rows
    assert {r.patient_id for r in rows} == {sim.ward[3].patient_id}
    assert "critical" in {r.severity for r in rows}
    first_critical = min(r.event_time for r in rows if r.severity == "critical")
    first_any = min(r.event_time for r in rows)
    assert first_any <= first_critical                  # warned before (or when) it became critical


def test_crash_after_delta_write_does_not_duplicate_alerts(pipeline):
    """The job dies after writing a batch to Delta but before committing it. On restart Spark
    replays that batch; the Delta transaction id makes the second write a no-op."""
    feed, alerts = pipeline
    calls = []

    def crash_once(batch_id):
        calls.append(batch_id)
        if len(calls) == 1:
            raise RuntimeError("simulated crash between Delta write and commit")

    with pytest.raises(Exception, match="simulated crash"):
        feed(series("heart_rate", [150] * 8 + [80] * 4), hook=crash_once)
    written = alerts().count()
    assert written == 1                                 # the batch did reach Delta before the crash

    feed([], hook=crash_once)                           # restart: same batch replayed
    assert calls[0] == calls[1]                         # it really was the same batch id
    assert alerts().count() == written                  # ...and nothing was written twice


def test_restart_continues_with_new_data(pipeline):
    feed, alerts = pipeline
    feed(series("heart_rate", [150] * 4))
    feed(series("heart_rate", [150] * 4, start=T + timedelta(minutes=6), prefix="later"))
    feed([])
    assert sorted(r.bucket_start for r in alerts().collect()) == [T, T + timedelta(minutes=5)]


def test_kafka_message_keeps_field_names(spark):
    """The JSON sent to vitals.alerts must use the column names consumers read (alert_id, ...)."""
    import json

    from vitals_stream.alerts import ALERT_COLUMNS, alert_messages
    row = {c: None for c in ALERT_COLUMNS} | {"alert_id": "abc", "patient_id": "P00001", "value": 141.0}
    df = spark.createDataFrame([row], "alert_id string, patient_id string, unit string, vital string, "
                               "severity string, direction string, threshold double, value double, "
                               "event_time timestamp, bucket_start timestamp, reading_id string, "
                               "raised_at timestamp")
    msg = alert_messages(df).first()
    assert msg.key == "P00001"
    assert json.loads(msg.value)["alert_id"] == "abc"
    assert set(json.loads(msg.value)) <= set(ALERT_COLUMNS)
