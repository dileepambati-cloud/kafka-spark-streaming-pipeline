"""
Simulated bedside monitors.

Each patient has a monitor that reads every vital once per `interval_s`. Values
drift around a per-patient baseline, and a few patients deteriorate (heart rate
up, SpO2 down) so the alert rules have something real to find.

Problems real device feeds have, on purpose:
  - late readings     a monitor goes offline, buffers, then flushes minutes later
  - out of order      readings from one device can arrive in a different order
  - duplicates        the device resends after a missed ack (same reading_id)
  - bad messages      truncated JSON, a value of "--" while a sensor is disconnected

All of it is driven by `random.Random(seed)`, so a test gets the same stream every time.
"""
import json
import random
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

from .events import NORMAL, UNITS, VITALS, VitalReading

BASELINE_SPREAD = {"heart_rate": 8, "spo2": 1.0, "resp_rate": 2, "systolic_bp": 10, "temp_c": 0.3}
NOISE = {"heart_rate": 3, "spo2": 0.6, "resp_rate": 1, "systolic_bp": 4, "temp_c": 0.08}
DECIMALS = {"heart_rate": 0, "spo2": 0, "resp_rate": 0, "systolic_bp": 0, "temp_c": 1}
# how far a deteriorating patient drifts from baseline at its worst (~30 min in)
DETERIORATION = {"heart_rate": 40, "spo2": -9, "resp_rate": 10, "systolic_bp": -25, "temp_c": 1.2}


def iso(ts: datetime) -> str:
    return ts.isoformat(timespec="milliseconds")


@dataclass
class Problems:
    late_pct: float = 3.0          # % of readings delayed by up to max_late_s
    max_late_s: int = 600
    duplicate_pct: float = 2.0     # % resent with the same reading_id
    bad_pct: float = 0.5           # % that are malformed


@dataclass
class Patient:
    patient_id: str
    device_id: str
    unit: str
    baseline: dict
    deteriorating: bool = False
    minutes_in: float = 0.0


@dataclass
class Simulator:
    patients: int = 20
    interval_s: int = 15
    seed: int = 7
    start: datetime = field(default_factory=lambda: datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc))
    problems: Problems = field(default_factory=Problems)
    deteriorating_pct: float = 10.0

    def __post_init__(self):
        self.rng = random.Random(self.seed)
        self.clock = self.start
        self._held = []                         # (release_time, message) for late readings
        self.ward = [self._admit(i) for i in range(1, self.patients + 1)]

    def _admit(self, n) -> Patient:
        unit = UNITS[(n - 1) % len(UNITS)]
        base = {}
        for v in VITALS:
            lo, hi = NORMAL[v]
            base[v] = (lo + hi) / 2 + self.rng.uniform(-1, 1) * BASELINE_SPREAD[v] / 2
        return Patient(
            patient_id=f"P{n:05d}",
            device_id=f"MON-{unit}-{n:03d}",
            unit=unit,
            baseline=base,
            deteriorating=self.rng.random() < self.deteriorating_pct / 100,
        )

    def _value(self, p: Patient, vital: str) -> float:
        v = p.baseline[vital] + self.rng.gauss(0, NOISE[vital])
        if p.deteriorating:                      # gets worse over ~30 minutes
            drift = min(p.minutes_in / 30, 1.0)
            v += DETERIORATION[vital] * drift
        if vital == "spo2":
            v = min(v, 100)
        return round(v, DECIMALS[vital]) if DECIMALS[vital] else float(round(v))

    def _reading(self, p: Patient, vital: str, at: datetime) -> VitalReading:
        return VitalReading(
            reading_id=str(uuid.UUID(int=self.rng.getrandbits(128))),
            device_id=p.device_id, patient_id=p.patient_id, unit=p.unit, vital=vital,
            value=self._value(p, vital),
            event_time=iso(at),
            sent_time=iso(at + timedelta(milliseconds=self.rng.randint(80, 900))),
        )

    def _damage(self, r: VitalReading) -> str:
        if self.rng.random() < 0.5:
            return r.to_json()[: self.rng.randint(10, 60)]              # truncated
        d = json.loads(r.to_json())
        d["value"] = "--"                                                # sensor disconnected
        return json.dumps(d)

    def tick(self):
        """One reading interval. Returns [(key, message_json)] in the order they would arrive."""
        p = self.problems
        out = []
        for patient in self.ward:
            for vital in VITALS:
                at = self.clock + timedelta(milliseconds=self.rng.randint(0, 2000))
                r = self._reading(patient, vital, at)
                roll = self.rng.random() * 100
                if roll < p.bad_pct:
                    out.append((r.key, self._damage(r)))
                    continue
                msg = r.to_json()
                if roll < p.bad_pct + p.late_pct:
                    delay = self.rng.randint(30, p.max_late_s)
                    late = json.loads(msg)
                    late["sent_time"] = iso(at + timedelta(seconds=delay))
                    self._held.append((at + timedelta(seconds=delay), r.key, json.dumps(late)))
                    continue
                out.append((r.key, msg))
                if self.rng.random() * 100 < p.duplicate_pct:
                    out.append((r.key, msg))                             # resend, same reading_id
            patient.minutes_in += self.interval_s / 60

        self.clock += timedelta(seconds=self.interval_s)
        released = [(k, m) for t, k, m in self._held if t <= self.clock]
        self._held = [h for h in self._held if h[0] > self.clock]
        self.rng.shuffle(out)                    # devices don't send in lockstep
        return out + released

    def run(self, minutes: float):
        """All messages for `minutes` of simulated time."""
        msgs = []
        for _ in range(int(minutes * 60 / self.interval_s)):
            msgs.extend(self.tick())
        return msgs

    def flush(self):
        """Anything still buffered on devices (late readings not yet due)."""
        held, self._held = self._held, []
        return [(k, m) for _, k, m in held]
