from collections import defaultdict
from datetime import datetime, timedelta

import pytest

from conftest import make_msg

pytest.importorskip("pyspark")
pytest.importorskip("delta")

T = datetime(2026, 12, 1, 9, 0)


@pytest.fixture
def pipeline(spark, tmp_path):
    """feed(messages): land a file, run ingest then windows once (availableNow).
    settle(): run both again with no new data, so a moved watermark can close windows."""
    from vitals_stream.ingest import Locations, read_files, run_until_done, start_ingest
    from vitals_stream.windows import start_windows
    landing = tmp_path / "landing"
    landing.mkdir()
    loc = Locations(str(tmp_path / "out"))
    n = {"files": 0}

    def run_once():
        run_until_done(start_ingest(read_files(spark, str(landing)), loc, available_now=True))
        run_until_done(start_windows(spark, loc, available_now=True))

    def feed(messages):
        n["files"] += 1
        (landing / f"batch_{n['files']:03d}.jsonl").write_text("\n".join(m for _, m in messages) + "\n")
        run_once()

    def settle(times=2):
        for _ in range(times):
            run_once()

    def table(name):
        return spark.read.format("delta").load(loc.table(name))

    return feed, settle, table


def steady(minutes, patients=("P00001",), vitals=("heart_rate",), start=T, every_s=15, base=80.0):
    """Clean readings every 15 s; value = base + minute index, so each minute has a known average."""
    msgs = []
    for p in patients:
        for v in vitals:
            for i in range(int(minutes * 60 / every_s)):
                t = start + timedelta(seconds=i * every_s)
                msgs.append(make_msg(f"{p}-{v}-{i}", t, value=base + i // 4, vital=v, patient=p))
    return msgs


def push_past(pipeline_feed):
    """Two readings far ahead in time. The first moves the watermark; the batch after it
    closes every earlier window - without relying on Spark running an empty batch."""
    for minutes in (120, 121):
        pipeline_feed([make_msg(f"push-{minutes}", T + timedelta(minutes=minutes), patient="P09999")])


def test_one_minute_windows_match_hand_count(pipeline):
    feed, settle, table = pipeline
    msgs = steady(20, patients=("P00001", "P00002"), vitals=("heart_rate", "spo2"))
    feed(msgs)
    push_past(feed)
    settle()

    rows = table("vitals_1min").where("patient_id != 'P09999'").collect()
    assert len(rows) == 2 * 2 * 20                       # patients x vitals x minutes
    for r in rows:
        minute = int((r.window_start - T).total_seconds() // 60)
        assert r.readings == 4
        assert r.avg_value == r.min_value == r.max_value == 80.0 + minute
        assert r.window_end - r.window_start == timedelta(minutes=1)
        assert r.late_readings == 0


def test_five_minute_sliding_windows(pipeline):
    feed, settle, table = pipeline
    feed(steady(20))
    push_past(feed)
    settle()
    rows = table("vitals_5min").where("patient_id = 'P00001'").collect()
    full = [r for r in rows if T <= r.window_start and r.window_end <= T + timedelta(minutes=20)]
    assert len(full) == 16                               # starts 09:00 .. 09:15, every minute
    for r in full:
        first = int((r.window_start - T).total_seconds() // 60)
        assert r.readings == 20
        assert r.min_value == 80.0 + first and r.max_value == 80.0 + first + 4
        assert r.avg_value == 80.0 + first + 2
    # edges: windows that started before the data only hold part of it
    assert min(r.readings for r in rows) == 4


def test_windows_wait_for_the_watermark(pipeline):
    feed, settle, table = pipeline
    feed(steady(30))
    settle()
    try:                                                 # table may not exist yet
        ends = [r.window_end for r in table("vitals_1min").collect()]
    except Exception:                                    # noqa: BLE001
        ends = []
    # nothing whose end is within 15 minutes of the newest reading can have been written yet
    newest = T + timedelta(minutes=30)
    assert all(e <= newest - timedelta(minutes=15) for e in ends)


def test_late_reading_inside_watermark_lands_in_its_window(pipeline):
    feed, settle, table = pipeline
    feed(steady(20))                                                  # 09:00 - 09:20
    late = make_msg("late", T + timedelta(minutes=12, seconds=30), value=200.0, lag_s=420)
    feed([late])                                                      # 7 min late, window still open
    push_past(feed)
    settle()
    w = table("vitals_1min").where(f"window_start = '{T + timedelta(minutes=12)}'").first()
    assert w.readings == 5 and w.max_value == 200.0 and w.late_readings == 1


def test_rerun_does_not_rewrite_windows(pipeline):
    feed, settle, table = pipeline
    feed(steady(20))
    push_past(feed)
    settle()
    before = table("vitals_1min").count()
    settle()
    assert table("vitals_1min").count() == before


def test_matches_simulator_feed(pipeline):
    """Messy simulated feed: every closed window agrees with a plain-Python count of the unique readings."""
    import json

    from vitals_stream.simulator import Problems, Simulator
    sim = Simulator(patients=4, seed=9, start=T, problems=Problems(late_pct=0, bad_pct=1))
    msgs = sim.run(20)
    feed, settle, table = pipeline
    feed(msgs)
    push_past(feed)
    settle()

    expected = defaultdict(set)
    for _, m in msgs:
        try:
            d = json.loads(m)
            float(d["value"])
        except (ValueError, KeyError, TypeError):
            continue
        t = datetime.fromisoformat(d["event_time"]).replace(tzinfo=None)
        expected[(d["patient_id"], d["vital"], t.replace(second=0, microsecond=0))].add(d["reading_id"])

    got = {(r.patient_id, r.vital, r.window_start): r.readings
           for r in table("vitals_1min").where("patient_id != 'P09999'").collect()}
    assert got == {k: len(v) for k, v in expected.items()}
