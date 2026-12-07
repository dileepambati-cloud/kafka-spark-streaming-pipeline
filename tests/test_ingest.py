import json
from datetime import datetime, timedelta

import pytest

from vitals_stream.simulator import Problems, Simulator

pyspark = pytest.importorskip("pyspark")
pytest.importorskip("delta")


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    from vitals_stream.spark import get_spark
    s = get_spark("ingest-tests", warehouse_dir=str(tmp_path_factory.mktemp("wh")))
    yield s
    s.stop()


@pytest.fixture
def run(spark, tmp_path):
    """Write a batch of messages as a new file, then run the job once (availableNow) over the folder."""
    from vitals_stream.ingest import Locations, read_files, run_until_done, start_ingest
    landing = tmp_path / "landing"
    landing.mkdir()
    loc = Locations(str(tmp_path / "out"))
    count = {"n": 0}

    def _run(messages):
        if messages:
            count["n"] += 1
            (landing / f"batch_{count['n']:03d}.jsonl").write_text("\n".join(m for _, m in messages) + "\n")
        run_until_done(start_ingest(read_files(spark, str(landing)), loc, available_now=True))
        return loc
    return _run


def table(spark, loc, name):
    from delta.tables import DeltaTable
    path = loc.table(name)
    if not DeltaTable.isDeltaTable(spark, path):
        return spark.createDataFrame([], "raw string")
    return spark.read.format("delta").load(path)


def expected(messages):
    """What the job should do, worked out in plain Python."""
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


def msg(reading_id, event_time, value=80.0, vital="heart_rate", patient="P00001"):
    t = event_time.isoformat(timespec="milliseconds")
    return (patient, json.dumps({
        "reading_id": reading_id, "device_id": "MON-ICU-001", "patient_id": patient, "unit": "ICU",
        "vital": vital, "value": value, "event_time": t, "sent_time": t}))




def test_every_message_is_accounted_for(spark, run):
    sim = Simulator(patients=5, seed=3)
    messages = sim.run(10) + sim.flush()
    ids, bad = expected(messages)
    loc = run(messages)

    readings = table(spark, loc, "readings")
    dead = table(spark, loc, "dead_letter")
    assert readings.count() == len(ids)                         # resends gone
    assert {r.reading_id for r in readings.select("reading_id").collect()} == ids
    assert dead.count() == bad
    assert bad > 0 and len(messages) > len(ids) + bad          # the feed really had duplicates


def test_dead_letter_keeps_raw_and_reason(spark, run):
    sim = Simulator(patients=10, seed=4, problems=Problems(late_pct=0, duplicate_pct=0, bad_pct=20))
    loc = run(sim.run(2))
    rows = table(spark, loc, "dead_letter").collect()
    reasons = {r.reason for r in rows}
    assert reasons == {"unparseable", "value_not_numeric"}
    for r in rows:
        if r.reason == "value_not_numeric":
            assert json.loads(r.raw)["value"] == "--"


def test_other_bad_messages(spark, run):
    t = datetime(2026, 12, 1, 8, 0)
    good = msg("a", t)
    no_id = ("P00001", json.loads(good[1]) | {"reading_id": None})
    unknown = ("P00001", json.loads(good[1]) | {"reading_id": "b", "vital": "glucose"})
    bad_time = ("P00001", json.loads(good[1]) | {"reading_id": "c", "event_time": "yesterday"})
    loc = run([good] + [(k, json.dumps(d)) for k, d in (no_id, unknown, bad_time)])
    reasons = sorted(r.reason for r in table(spark, loc, "dead_letter").collect())
    assert reasons == ["bad_event_time", "missing_ids", "unknown_vital"]
    assert table(spark, loc, "readings").count() == 1


def test_readings_are_typed(spark, run):
    from vitals_stream.ingest import READING_COLUMNS
    sim = Simulator(patients=3, seed=5, problems=Problems(bad_pct=0))
    loc = run(sim.run(3) + sim.flush())
    readings = table(spark, loc, "readings")
    assert readings.columns == READING_COLUMNS
    types = dict(readings.dtypes)
    assert types["value"] == "double" and types["event_time"] == "timestamp"
    assert readings.where("lag_seconds < 0 or lag_seconds > 600").count() == 0


def test_rerun_without_new_data_adds_nothing(spark, run):
    sim = Simulator(patients=3, seed=6)
    loc = run(sim.run(3))
    before = table(spark, loc, "readings").count()
    loc = run([])                                             # nothing new, same checkpoint
    assert table(spark, loc, "readings").count() == before


def test_restart_picks_up_only_new_data(spark, run):
    sim = Simulator(patients=3, seed=7, problems=Problems(late_pct=0, duplicate_pct=0, bad_pct=0))
    first = sim.run(3)
    loc = run(first)
    second = sim.run(3)
    loc = run(second)
    assert table(spark, loc, "readings").count() == len(first) + len(second)


def test_resend_in_a_later_batch_is_dropped(spark, run):
    t = datetime(2026, 12, 1, 8, 0)
    loc = run([msg("r1", t), msg("r2", t + timedelta(seconds=15))])
    loc = run([msg("r1", t), msg("r3", t + timedelta(seconds=30))])   # r1 resent after the restart
    ids = sorted(r.reading_id for r in table(spark, loc, "readings").collect())
    assert ids == ["r1", "r2", "r3"]


def test_late_reading_inside_watermark_is_kept_outside_is_dropped(spark, run):
    t = datetime(2026, 12, 1, 9, 0)
    loc = run([msg("now", t)])                                       # watermark -> 08:45
    loc = run([msg("late_8m", t - timedelta(minutes=8)),             # inside 15 min: kept
               msg("late_40m", t - timedelta(minutes=40)),           # older than watermark: dropped
               msg("next", t + timedelta(seconds=15))])
    ids = sorted(r.reading_id for r in table(spark, loc, "readings").collect())
    assert ids == ["late_8m", "next", "now"]
