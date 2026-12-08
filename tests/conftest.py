import json
import os
import sys
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "scripts"))

# Spark hands timestamps back to Python in the local timezone; pin it so the
# expected datetimes in the tests mean the same thing on any machine.
os.environ["TZ"] = "UTC"
time.tzset()


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    """One local Spark session for every streaming test module."""
    pytest.importorskip("pyspark")
    pytest.importorskip("delta")
    from vitals_stream.spark import get_spark
    s = get_spark("vitals-tests", warehouse_dir=str(tmp_path_factory.mktemp("wh")))
    yield s
    s.stop()


def make_msg(reading_id, event_time, value=80.0, vital="heart_rate", patient="P00001", lag_s=0):
    """One Kafka-style (key, json) message. event_time is a naive datetime, read as UTC."""
    from datetime import timedelta
    t = event_time.isoformat(timespec="milliseconds")
    sent = (event_time + timedelta(seconds=lag_s)).isoformat(timespec="milliseconds")
    return (patient, json.dumps({
        "reading_id": reading_id, "device_id": "MON-ICU-001", "patient_id": patient, "unit": "ICU",
        "vital": vital, "value": value, "event_time": t, "sent_time": sent}))
