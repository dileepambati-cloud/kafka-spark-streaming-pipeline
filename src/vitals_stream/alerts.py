"""
Stage 3: alerts, straight off the readings table - they don't wait for windows to close.

    readings (Delta, streamed)
       |  classify each reading against RULES -> severity (critical / warning) or nothing
       |  keep breaches only
       |  withWatermark(event_time, 15 min)
       |  dropDuplicatesWithinWatermark(patient, vital, severity, 5-min bucket)     no alert storms
       v
    foreachBatch:  Delta `alerts` (idempotent per batch)  ->  Kafka `vitals.alerts`

Storm control: a deteriorating patient breaches on every reading (every 15 s). Nurses need
one alert per problem, not forty, so an alert is raised for the first breach of each
patient + vital + severity in each 5-minute bucket. A warning that turns critical still
raises a new alert straight away because severity is part of the key.

Exactly-once into Delta: foreachBatch can replay a batch after a crash. Each Delta write
carries txnAppId + txnVersion (= batch id), so Delta skips a batch it has already
committed. Kafka has no such check, so a replayed batch can re-send an alert - consumers
de-duplicate on `alert_id`, which is deterministic (same breach -> same id).
"""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .ingest import WATERMARK, Locations

# (vital, severity, direction, threshold) - checked in order, so critical before warning.
# Adult thresholds in the spirit of early-warning scores; a real unit tunes these.
RULES = [
    ("heart_rate", "critical", "high", 130), ("heart_rate", "critical", "low", 40),
    ("heart_rate", "warning", "high", 110), ("heart_rate", "warning", "low", 50),
    ("spo2", "critical", "low", 90), ("spo2", "warning", "low", 93),
    ("resp_rate", "critical", "high", 28), ("resp_rate", "critical", "low", 8),
    ("resp_rate", "warning", "high", 24),
    ("systolic_bp", "critical", "low", 85), ("systolic_bp", "critical", "high", 200),
    ("systolic_bp", "warning", "low", 95), ("systolic_bp", "warning", "high", 180),
    ("temp_c", "critical", "high", 39.5), ("temp_c", "warning", "high", 38.3),
    ("temp_c", "warning", "low", 35.5),
]

BUCKET = "5 minutes"
ALERT_COLUMNS = ["alert_id", "patient_id", "unit", "vital", "severity", "direction", "threshold",
                 "value", "event_time", "bucket_start", "reading_id", "raised_at"]


def _first_match(field):
    """CASE over RULES returning `field` of the first rule the reading breaks (NULL if none)."""
    expr = None
    for vital, severity, direction, threshold in RULES:
        breaks = (F.col("vital") == vital) & (
            (F.col("value") > threshold) if direction == "high" else (F.col("value") < threshold))
        out = {"severity": F.lit(severity), "direction": F.lit(direction),
               "threshold": F.lit(float(threshold))}[field]
        expr = F.when(breaks, out) if expr is None else expr.when(breaks, out)
    return expr


def classify(readings: DataFrame) -> DataFrame:
    """Adds severity / direction / threshold. Works on batch and streaming DataFrames."""
    return (readings.withColumn("severity", _first_match("severity"))
            .withColumn("direction", _first_match("direction"))
            .withColumn("threshold", _first_match("threshold")))


def breaches(readings: DataFrame, watermark=WATERMARK) -> DataFrame:
    bucket = F.window("event_time", BUCKET).start
    return (
        classify(readings).where(F.col("severity").isNotNull())
        .withColumn("bucket_start", bucket)
        .withWatermark("event_time", watermark)
        .dropDuplicatesWithinWatermark(["patient_id", "vital", "severity", "bucket_start"])
        .withColumn("alert_id", F.sha2(F.concat_ws("|", "patient_id", "vital", "severity",
                                                   F.col("bucket_start").cast("string")), 256))
        .withColumn("raised_at", F.current_timestamp())
        .select(*ALERT_COLUMNS)
    )


def alert_messages(df: DataFrame) -> DataFrame:
    """key = patient (a patient's alerts stay in order on one partition), value = alert as JSON."""
    return df.select(
        F.col("patient_id").alias("key"),
        # alias each field: a bare cast would rename it to "CAST(alert_id AS STRING)"
        F.to_json(F.struct(*[F.col(c).cast("string").alias(c) for c in ALERT_COLUMNS])).alias("value"))


def publish(df: DataFrame, bootstrap: str, topic="vitals.alerts"):
    (alert_messages(df).write.format("kafka")
     .option("kafka.bootstrap.servers", bootstrap)
     .option("topic", topic)
     .save())


def start_alerts(spark: SparkSession, loc: Locations, bootstrap=None, topic="vitals.alerts",
                 available_now=False, every="10 seconds", after_delta_write=None):
    """after_delta_write(batch_id) is a hook for tests: called between the Delta write and Kafka."""
    target = loc.table("alerts")
    app_id = f"vitals-alerts:{target}"

    def write_batch(batch: DataFrame, batch_id: int):
        batch.persist()
        (batch.write.format("delta").mode("append")
         .option("txnAppId", app_id).option("txnVersion", batch_id)
         .save(target))
        if after_delta_write:
            after_delta_write(batch_id)
        if bootstrap and not batch.isEmpty():
            publish(batch, bootstrap, topic)
        batch.unpersist()

    w = (breaches(spark.readStream.format("delta").load(loc.table("readings")))
         .writeStream.foreachBatch(write_batch)
         .option("checkpointLocation", loc.checkpoint("alerts"))
         .queryName("alerts"))
    w = w.trigger(availableNow=True) if available_now else w.trigger(processingTime=every)
    return [w.start()]
