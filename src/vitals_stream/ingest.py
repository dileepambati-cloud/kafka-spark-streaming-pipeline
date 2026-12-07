"""
Stage 1 of the streaming job: Kafka -> parsed, validated, deduplicated readings.

    vitals.raw (Kafka)
       |  from_json with an all-string schema (a "--" can't break the parser)
       |  cast value / event_time, check required fields
       |---- invalid ----> dead_letter   raw message + reason + Kafka partition/offset
       |
       |  withWatermark(event_time, 15 min)
       |  dropDuplicatesWithinWatermark(reading_id)    device resends
       v
    readings (Delta)

Watermark: device readings can arrive up to 10 minutes late (offline monitors flushing
their buffer). The watermark is 15 minutes, so those are still kept and deduplicated;
anything later than that is dropped by Spark - that's the trade-off for bounded state.

Both sinks are append-only Delta tables, each with its own checkpoint. Kafka offsets
are in the checkpoint, so a restart continues from the last committed micro-batch:
no gaps, and Delta's idempotent writes mean no doubles.
"""
from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from .events import FIELDS, VITALS

RAW_SCHEMA = StructType([StructField(f, StringType(), True) for f in FIELDS])
WATERMARK = "15 minutes"

READING_COLUMNS = ["reading_id", "device_id", "patient_id", "unit", "vital", "value",
                   "event_time", "sent_time", "lag_seconds", "kafka_partition", "kafka_offset", "ingested_at"]
DEAD_LETTER_COLUMNS = ["raw", "reason", "kafka_partition", "kafka_offset", "ingested_at"]


@dataclass(frozen=True)
class Locations:
    """Where a run keeps its tables and checkpoints."""
    root: str

    def table(self, name):
        return str(Path(self.root) / "tables" / name)

    def checkpoint(self, name):
        return str(Path(self.root) / "checkpoints" / name)


def read_kafka(spark: SparkSession, bootstrap: str, topic="vitals.raw",
               starting_offsets="earliest") -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "false")          # retention can expire offsets on a long-stopped job
        .option("maxOffsetsPerTrigger", 20000)
        .load()
        .select(F.col("value").cast("string").alias("raw"),
                F.col("partition").alias("kafka_partition"),
                F.col("offset").alias("kafka_offset"))
    )


def read_files(spark: SparkSession, path: str) -> DataFrame:
    """Same shape as read_kafka, from a folder of JSON-lines files. Used by tests and replays."""
    return (
        spark.readStream.format("text").load(path)
        .select(F.col("value").alias("raw"),
                F.lit(None).cast("int").alias("kafka_partition"),
                F.lit(None).cast("long").alias("kafka_offset"))
    )


def _reason():
    """First problem found, or NULL for a good message."""
    r = F.col("r")
    vitals = F.array(*[F.lit(v) for v in VITALS])
    return (
        # get_json_object is NULL for text that isn't valid JSON (truncated messages)
        F.when(F.get_json_object("raw", "$").isNull() | r.isNull(), "unparseable")
        .when(r["reading_id"].isNull() | r["patient_id"].isNull() | r["device_id"].isNull(), "missing_ids")
        .when(~F.array_contains(vitals, r["vital"]), "unknown_vital")
        .when(F.col("value_d").isNull(), "value_not_numeric")
        .when(F.col("event_ts").isNull(), "bad_event_time")
    )


def parse(raw: DataFrame) -> DataFrame:
    """Adds `r` (parsed struct), typed helper columns and `reason` (NULL when valid)."""
    return (
        raw.withColumn("r", F.from_json("raw", RAW_SCHEMA, {"mode": "PERMISSIVE"}))
        .withColumn("value_d", F.expr("try_cast(r.value AS DOUBLE)"))
        .withColumn("event_ts", F.expr("try_cast(r.event_time AS TIMESTAMP)"))
        .withColumn("sent_ts", F.expr("try_cast(r.sent_time AS TIMESTAMP)"))
        .withColumn("ingested_at", F.current_timestamp())
        .withColumn("reason", _reason())
    )


def valid_readings(parsed: DataFrame, watermark=WATERMARK) -> DataFrame:
    good = parsed.where(F.col("reason").isNull()).select(
        "r.reading_id", "r.device_id", "r.patient_id", "r.unit", "r.vital",
        F.col("value_d").alias("value"),
        F.col("event_ts").alias("event_time"),
        F.col("sent_ts").alias("sent_time"),
        (F.col("sent_ts").cast("double") - F.col("event_ts").cast("double")).alias("lag_seconds"),
        "kafka_partition", "kafka_offset", "ingested_at",
    )
    return good.withWatermark("event_time", watermark).dropDuplicatesWithinWatermark(["reading_id"])


def dead_letters(parsed: DataFrame) -> DataFrame:
    return parsed.where(F.col("reason").isNotNull()).select(*DEAD_LETTER_COLUMNS)


def start_ingest(raw: DataFrame, loc: Locations, available_now=False, every="10 seconds"):
    """Start both sinks. available_now=True processes what's there and stops (batch-style runs, tests)."""
    parsed = parse(raw)

    def sink(df, name):
        w = (df.writeStream.format("delta").outputMode("append")
             .option("checkpointLocation", loc.checkpoint(name))
             .queryName(name))
        w = w.trigger(availableNow=True) if available_now else w.trigger(processingTime=every)
        return w.start(loc.table(name))

    return [sink(valid_readings(parsed), "readings"), sink(dead_letters(parsed), "dead_letter")]


def run_until_done(queries):
    for q in queries:
        q.awaitTermination()
    for q in queries:
        if q.exception():
            raise q.exception()
