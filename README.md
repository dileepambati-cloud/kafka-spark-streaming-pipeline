# Kafka + Spark Structured Streaming: Patient Vitals

[![CI](https://github.com/dileepambati-cloud/kafka-spark-streaming-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/dileepambati-cloud/kafka-spark-streaming-pipeline/actions/workflows/ci.yml)
![Kafka](https://img.shields.io/badge/Kafka-3.8-231F20)
![Spark](https://img.shields.io/badge/Spark-3.5-E25A1C)
![License](https://img.shields.io/badge/license-MIT-green)

Bedside monitors stream patient vitals (heart rate, SpO2, respiratory rate, blood pressure,
temperature) into Kafka. A Spark Structured Streaming job reads them, drops duplicates,
handles late readings with watermarks, computes per-patient windows, raises alerts, and
writes everything to Delta/Parquet with checkpoints so a restart picks up exactly where it
stopped.

> All data is simulated - `src/vitals_stream/simulator.py`. No real patient data.

## Architecture

```
 bedside monitors            Kafka                     Spark Structured Streaming                 storage
 (simulator)          ┌────────────────┐     ┌──────────────────────────────────────┐     ┌──────────────────┐
 20 patients ────────>│ vitals.raw     │────>│ parse + validate  -> bad messages      │────>│ readings (Delta) │
 5 vitals / 15 s      │ 3 partitions,  │     │ dedupe by reading_id (watermark)       │     │ windows  (Delta) │
 key = patient_id     │ key=patient_id │     │ 1-min / 5-min windows on event_time    │     │ alerts   (Delta) │
                      ├────────────────┤     │ alert rules                            │     │ checkpoints      │
                      │ vitals.alerts  │<────│                                        │     └──────────────────┘
                      └────────────────┘     └──────────────────────────────────────┘
```

## The feed

One JSON message per vital per reading, keyed by `patient_id` so a patient's readings stay
on one partition:

```json
{"reading_id": "8f0c...", "device_id": "MON-ICU-007", "patient_id": "P00007", "unit": "ICU",
 "vital": "heart_rate", "value": 88.0,
 "event_time": "2026-12-01T08:03:21.512+00:00", "sent_time": "2026-12-01T08:03:22.040+00:00"}
```

`event_time` is when the device measured it; all windows use it. Real device feeds are messy,
so the simulator is too:

| Problem | Default | What it looks like |
|---|---|---|
| Late readings | 3% | monitor offline, buffers, flushes up to 10 minutes later |
| Out of order | (follows from late) | older event_time arriving after newer ones |
| Duplicates | 2% | resend after a missed ack - same `reading_id`, same payload |
| Bad messages | 0.5% | truncated JSON, or `"value": "--"` when a sensor is disconnected |

About 10% of patients deteriorate over ~30 minutes (heart rate and resp rate up, SpO2 and BP
down), which is what the alert rules will catch.

## Run it

```bash
python -m venv .venv
source .venv/bin/activate              # Windows: .venv\Scripts\activate
pip install -r requirements.txt

docker compose up -d                   # Kafka on localhost:9092, UI on :8080
python scripts/produce.py --minutes 30                       # 30 simulated minutes, fast
python scripts/produce.py --minutes 60 --realtime --speed 10 # watch it arrive
python scripts/produce.py --minutes 5 --dry-run > sample.jsonl
```

The producer creates `vitals.raw` (3 partitions) and `vitals.alerts`, and runs with
`enable.idempotence=true, acks=all`, so broker retries never write a message twice.
Device resends are a separate issue - those are real duplicates in the data, handled downstream.

## Tests

```bash
python -m pytest -m "not kafka"                       # no broker needed
KAFKA_BOOTSTRAP=localhost:9092 python -m pytest -m kafka
```

CI runs the unit tests, then a second job against a real Kafka broker (service container):
round trip through a fresh topic, every patient's messages on exactly one partition, and a
5-minute producer run.

## Roadmap

- [x] Device simulator with late / out-of-order / duplicate / bad messages
- [x] Kafka producer (idempotent, keyed by patient), docker compose, CI with a real broker
- [ ] Spark consumer: parse, validate, dead-letter bad messages, dedupe with watermark
- [ ] Windowed aggregations (1-min tumbling, 5-min sliding) with a watermark for late data
- [ ] Alert rules -> Delta + `vitals.alerts` topic; checkpoint restart test
- [ ] End-to-end run in CI: Kafka -> Spark -> Delta

## License

MIT
