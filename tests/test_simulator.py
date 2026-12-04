import json
from collections import Counter
from datetime import datetime

from vitals_stream.events import FIELDS, NORMAL, VITALS
from vitals_stream.simulator import Problems, Simulator


def clean():
    return Problems(late_pct=0, duplicate_pct=0, bad_pct=0)


def parse(msgs):
    good, bad = [], 0
    for _, m in msgs:
        try:
            d = json.loads(m)
            float(d["value"])
            good.append(d)
        except (ValueError, KeyError):
            bad += 1
    return good, bad


def lag_s(d):
    return (datetime.fromisoformat(d["sent_time"]) - datetime.fromisoformat(d["event_time"])).total_seconds()


def test_same_seed_same_stream():
    a = Simulator(patients=5, seed=1).run(2)
    b = Simulator(patients=5, seed=1).run(2)
    assert a == b
    assert a != Simulator(patients=5, seed=2).run(2)


def test_every_device_reads_every_vital_each_tick():
    sim = Simulator(patients=4, problems=clean())
    msgs = sim.tick()
    assert len(msgs) == 4 * len(VITALS)
    good, _ = parse(msgs)
    assert Counter((d["patient_id"], d["vital"]) for d in good) == \
        Counter((f"P{n:05d}", v) for n in range(1, 5) for v in VITALS)


def test_messages_have_the_schema_and_key():
    msgs = Simulator(patients=3, problems=Problems(bad_pct=0)).run(1)
    for key, m in msgs:
        d = json.loads(m)
        assert tuple(d) == FIELDS
        assert key == d["patient_id"]
        assert d["device_id"].startswith("MON-" + d["unit"])


def test_clean_feed_has_no_problems():
    sim = Simulator(patients=10, problems=clean())
    good, bad = parse(sim.run(10) + sim.flush())
    assert bad == 0
    assert len({d["reading_id"] for d in good}) == len(good)
    assert max(lag_s(d) for d in good) < 1


def test_problem_rates_roughly_as_configured():
    sim = Simulator(patients=20, seed=7)
    msgs = sim.run(30) + sim.flush()
    good, bad = parse(msgs)
    dups = len(good) - len({d["reading_id"] for d in good})
    late = sum(lag_s(d) > 30 for d in good)
    n = len(msgs)
    assert 0.002 < bad / n < 0.01          # 0.5% configured
    assert 0.01 < dups / n < 0.03          # 2%
    assert 0.02 < late / n < 0.045         # 3%
    assert max(lag_s(d) for d in good) <= 600


def test_late_readings_arrive_after_newer_ones():
    sim = Simulator(patients=10, problems=Problems(late_pct=20, duplicate_pct=0, bad_pct=0))
    good, _ = parse(sim.run(15) + sim.flush())
    times = [datetime.fromisoformat(d["event_time"]) for d in good]
    out_of_order = sum(1 for a, b in zip(times, times[1:], strict=False) if b < a)
    assert out_of_order > len(times) * 0.05


def test_duplicates_keep_reading_id():
    sim = Simulator(patients=10, problems=Problems(late_pct=0, duplicate_pct=50, bad_pct=0))
    good, _ = parse(sim.run(1))
    by_id = Counter(d["reading_id"] for d in good)
    resent = [rid for rid, c in by_id.items() if c > 1]
    assert resent
    copies = [d for d in good if d["reading_id"] == resent[0]]
    assert all(c == copies[0] for c in copies)         # exact same payload


def test_bad_messages_are_truncated_or_missing_value():
    sim = Simulator(patients=20, problems=Problems(late_pct=0, duplicate_pct=0, bad_pct=30))
    kinds = Counter()
    for _, m in sim.run(1):
        try:
            d = json.loads(m)
        except ValueError:
            kinds["truncated"] += 1
            continue
        if d["value"] == "--":
            kinds["no_value"] += 1
    assert kinds["truncated"] > 0 and kinds["no_value"] > 0


def test_stable_patients_stay_mostly_normal():
    sim = Simulator(patients=20, deteriorating_pct=0, problems=clean())
    good, _ = parse(sim.run(20))
    outside = sum(not (NORMAL[d["vital"]][0] - 5 <= d["value"] <= NORMAL[d["vital"]][1] + 5) for d in good)
    assert outside / len(good) < 0.01


def test_deteriorating_patient_trends_worse():
    sim = Simulator(patients=1, deteriorating_pct=100, problems=clean())
    good, _ = parse(sim.run(40))
    hr = [d["value"] for d in good if d["vital"] == "heart_rate"]
    spo2 = [d["value"] for d in good if d["vital"] == "spo2"]
    assert sum(hr[-10:]) / 10 > sum(hr[:10]) / 10 + 25
    assert sum(spo2[-10:]) / 10 < sum(spo2[:10]) / 10 - 5


def test_event_time_moves_with_the_clock():
    sim = Simulator(patients=2, interval_s=15, problems=clean())
    good, _ = parse(sim.run(5))
    span = max(datetime.fromisoformat(d["event_time"]) for d in good) - sim.start
    assert 270 <= span.total_seconds() <= 302          # 5 minutes of 15s ticks
