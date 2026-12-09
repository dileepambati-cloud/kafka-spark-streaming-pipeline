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

## Quick start

Three terminals:

```bash
# 1 - Kafka
docker compose up -d

# 2 - the streaming job (ingest, windows, alerts); Ctrl+C to stop, rerun to resume
python scripts/run_stream.py

# 3 - monitors sending readings at 10x real time, and the live alert feed
python scripts/produce.py --minutes 60 --realtime --speed 10 &
python scripts/watch_alerts.py
```

Tables land in `./data/tables/` (Delta): `readings`, `dead_letter`, `vitals_1min`, `vitals_5min`,
`alerts`. Kafka UI at http://localhost:8080 shows both topics.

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

## Streaming ingest (Spark)

`src/vitals_stream/ingest.py` - Kafka -> two Delta tables, each with its own checkpoint.

```
vitals.raw ──> from_json (all-string schema) ──> checks ──┬── bad ──> dead_letter   raw message + reason + partition/offset
                                                          │
                                                          └── good ─> watermark 15 min on event_time
                                                                      dropDuplicatesWithinWatermark(reading_id)
                                                                      ──> readings
```

| Check | Dead-letter reason |
|---|---|
| not valid JSON (truncated) | `unparseable` |
| no reading / patient / device id | `missing_ids` |
| vital not one of the five | `unknown_vital` |
| value isn't a number (`"--"`) | `value_not_numeric` |
| event_time can't be parsed | `bad_event_time` |

Nothing is dropped silently: every message ends up in `readings` or `dead_letter`, except device
resends (same `reading_id`), which is the point.

**Why a 15-minute watermark.** Monitors can flush readings up to 10 minutes late. The watermark
has to be longer than that, or Spark would throw those readings away as too late. It also bounds
how long Spark keeps reading_ids in state for deduplication - a resend arriving within 15 minutes
is caught, even if it lands in a later micro-batch or after a restart. Readings later than that
are dropped; that's the trade-off for state that doesn't grow forever. State is kept in RocksDB.

**Restarts.** Kafka offsets and dedupe state live in the checkpoint, so stopping and starting the
job continues from the last committed micro-batch - nothing skipped, nothing written twice.

```bash
python scripts/run_stream.py                 # Kafka -> ./data/tables, runs until Ctrl+C
python scripts/run_stream.py --once          # process what's in Kafka now, then stop
python scripts/produce.py --minutes 5 --dry-run > sample/a.jsonl
python scripts/run_stream.py --source files --path sample/ --once     # replay files, no Kafka
```

The tests run the real streaming job over JSON-lines files (same shape as the Kafka source) with
`availableNow` triggers, one run per batch, and check: every message accounted for, each
dead-letter reason, resends dropped even when they arrive in a later run, a rerun adds nothing,
a restart only reads new data, and a reading 8 minutes late is kept while one 40 minutes late is
dropped by the watermark.

## Windows (Spark)

`src/vitals_stream/windows.py` - a second streaming stage that reads the `readings` Delta table.

| Table | Window | Per | Columns |
|---|---|---|---|
| `vitals_1min` | 1 min tumbling | patient, unit, vital | readings, avg / min / max / stddev, late_readings |
| `vitals_5min` | 5 min, sliding every 1 min | patient, unit, vital | same - each reading counts in five windows, which smooths the trend |

Both use the same 15-minute watermark on `event_time` and **append** output mode: a window is written
once, after the watermark passes its end, and never changes afterwards. A reading that arrives
7 minutes late still lands in its own minute because that window hasn't been closed yet;
`late_readings` counts how many in each window took over a minute to arrive (a flaky monitor shows
up here). The price of final results is delay - a window appears about 15 minutes after it ends.
Alerts don't wait for that; they come straight off `readings` (next stage).

Reading from Delta rather than Kafka gives the window stage its own checkpoint: it can be stopped,
changed and rebuilt without touching ingest.

Tests (same file-replay approach as ingest) check every 1-minute window against a hand count,
16 full sliding windows of 20 readings each with the right min / max / average, that no window
newer than the watermark is ever written, that a 7-minute-late reading lands in its own window and
is counted as late, that a rerun adds nothing, and that a messy simulated feed (duplicates, bad
messages) gives exactly the counts a plain-Python tally of unique readings does.

## Alerts (Spark)

`src/vitals_stream/alerts.py` - a third stage, also streaming from `readings`, so alerts fire as
soon as a reading arrives instead of waiting for windows to close.

| Vital | Warning | Critical |
|---|---|---|
| heart_rate | > 110 or < 50 | > 130 or < 40 |
| spo2 | < 93 | < 90 |
| resp_rate | > 24 | > 28 or < 8 |
| systolic_bp | < 95 or > 180 | < 85 or > 200 |
| temp_c | > 38.3 or < 35.5 | > 39.5 |

**No alert storms.** A deteriorating patient breaks a threshold on every reading - every 15 seconds.
One alert is raised for the first breach of each patient + vital + severity in each 5-minute bucket
(`dropDuplicatesWithinWatermark`). Severity is part of the key, so a warning that turns critical
raises a new alert immediately.

**Exactly once into Delta, at-least-once into Kafka.** Alerts are written in `foreachBatch`: first to
the `alerts` Delta table, then to the `vitals.alerts` topic. If the job dies mid-batch, Spark replays
that batch on restart. The Delta write carries `txnAppId` + `txnVersion` (the batch id), so Delta
recognises a batch it already committed and skips it. Kafka can't do that, so a replay may re-send
an alert; `alert_id` is a hash of patient, vital, severity and bucket, so the same breach always has
the same id and consumers drop repeats (`scripts/watch_alerts.py` does).

```bash
python scripts/watch_alerts.py           # live alert feed from Kafka
```
```
!! 2026-12-01 09:14:30  P00004 (TELEMETRY)  spo2 88.0  below 90.0  [critical]
```

Tests cover each threshold (and that a value exactly on a critical line is only a warning), 40
identical critical readings giving 2 alerts not 40, warning -> critical escalation inside one bucket,
the deterministic `alert_id`, a simulated ward where only the one deteriorating patient alerts, and a
**crash test**: the job is killed after writing a batch to Delta but before Spark commits it; after
restart the same batch id is replayed and the alert count doesn't change.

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
KAFKA_BOOTSTRAP=localhost:9092 python -m pytest -m kafka     # round trip + full end-to-end
```

CI runs the unit and Spark streaming tests (Java 17; the job fails if any Spark test is skipped),
then a second job against a real Kafka broker (service container) - see *End to end in CI* below:
round trip through a fresh topic with every patient's messages on exactly one partition, and the
full pipeline run.

## End to end in CI

The `kafka` CI job starts a real broker and runs `tests/test_end_to_end.py`:

1. the simulator sends 40 minutes for 6 patients (one deteriorating) through the idempotent producer
   into a fresh 3-partition topic
2. Spark reads it with the Kafka source and runs ingest -> windows -> alerts, three times (the last two
   with a reading two hours later, to move the watermark past every window)
3. checks: every message is in `readings` exactly once or in `dead_letter`; Kafka partition/offset are
   kept and each patient sits on one partition; every patient x vital has its 40 one-minute windows;
   alerts exist only for the deteriorating patient and the `alert_id`s on the `vitals.alerts` topic are
   exactly the ones in the Delta table; a further pass with nothing new changes no table.

The job then runs the README commands themselves (`produce.py`, `run_stream.py --once` twice), so the
documented way of running it can't silently break.

## Project layout

```
src/vitals_stream/
  events.py       message schema, vitals, normal ranges
  simulator.py    bedside monitors with late / duplicate / bad messages, deteriorating patients
  producer.py     idempotent Kafka producer, topic setup
  spark.py        Spark session (Delta, RocksDB state, Kafka connector)
  ingest.py       stage 1: parse, validate, dead-letter, dedupe   -> readings, dead_letter
  windows.py      stage 2: 1-min / 5-min windows                    -> vitals_1min, vitals_5min
  alerts.py       stage 3: thresholds, storm control                -> alerts (+ vitals.alerts topic)
scripts/          produce.py, run_stream.py, watch_alerts.py
tests/            unit, Spark streaming (file replay), Kafka + end-to-end
```

## What I'd add for production

- Schema registry (Avro/Protobuf) instead of JSON, so a device firmware change can't break parsing
- Thresholds per patient / unit from a table (a COPD patient's normal SpO2 is lower), not constants
- Run on Databricks or EMR with the checkpoint and tables on cloud storage; Kafka on MSK / Confluent
- Metrics from `StreamingQueryListener` (input rate, batch duration, state size, watermark lag) into
  the monitoring stack, with an alert when the pipeline itself falls behind

## Roadmap

- [x] Device simulator with late / out-of-order / duplicate / bad messages
- [x] Kafka producer (idempotent, keyed by patient), docker compose, CI with a real broker
- [x] Spark consumer: parse, validate, dead-letter bad messages, dedupe with watermark
- [x] Windowed aggregations (1-min tumbling, 5-min sliding) with a watermark for late data
- [x] Alert rules -> Delta + `vitals.alerts` topic; checkpoint restart test
- [x] End-to-end run in CI: Kafka -> Spark -> Delta -> Kafka

## License

MIT
