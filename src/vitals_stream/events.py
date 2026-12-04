"""
The event that bedside monitors send, one per vital per reading.

    {
      "reading_id":  "8f0c...",              unique per reading - a resend keeps the same id
      "device_id":   "MON-ICU-007",
      "patient_id":  "P00042",
      "unit":        "ICU",
      "vital":       "heart_rate",           heart_rate | spo2 | resp_rate | systolic_bp | temp_c
      "value":       88.0,
      "event_time":  "2026-12-04T14:03:21.512+00:00",   when the device measured it
      "sent_time":   "2026-12-04T14:03:22.040+00:00"    when it left the device
    }

event_time is what all windows and watermarks use. sent_time - event_time is how
late a reading is; devices buffer while offline, so it can be minutes.
"""
import json
from dataclasses import asdict, dataclass

VITALS = ("heart_rate", "spo2", "resp_rate", "systolic_bp", "temp_c")
UNITS = ("ICU", "ED", "MED_SURG", "TELEMETRY")

# normal adult resting ranges, used by the simulator and later by the alert rules
NORMAL = {
    "heart_rate": (60, 100),
    "spo2": (95, 100),
    "resp_rate": (12, 20),
    "systolic_bp": (100, 139),
    "temp_c": (36.1, 37.5),
}

FIELDS = ("reading_id", "device_id", "patient_id", "unit", "vital", "value", "event_time", "sent_time")


@dataclass(frozen=True)
class VitalReading:
    reading_id: str
    device_id: str
    patient_id: str
    unit: str
    vital: str
    value: float
    event_time: str
    sent_time: str

    def to_json(self) -> str:
        return json.dumps(asdict(self), separators=(",", ":"))

    @property
    def key(self) -> str:
        """Kafka key: one patient always lands on one partition, so their readings stay in order."""
        return self.patient_id
