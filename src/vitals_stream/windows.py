"""
Stage 2: per-patient windows over the clean readings.

    readings (Delta, streamed)
       |  withWatermark(event_time, 15 min)
       |---- window 1 min (tumbling)            ----> vitals_1min
       |---- window 5 min, sliding every 1 min  ----> vitals_5min

Both run in append mode: a window is written once, when the watermark passes its end,
so a row in these tables is final - a late reading can't change it afterwards. The cost
is delay: a window shows up ~15 minutes after it closes. The alert stage (next) reads
readings directly, so alerts don't wait for that.

Reading from the readings table (instead of straight from Kafka) means ingest and
aggregation have separate checkpoints and can be restarted or rebuilt independently.
"""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .ingest import WATERMARK, Locations

WINDOW_COLUMNS = ["window_start", "window_end", "patient_id", "unit", "vital", "readings",
                  "avg_value", "min_value", "max_value", "stddev_value", "late_readings", "computed_at"]

LATE_AFTER_S = 60          # a reading that took more than a minute to arrive counts as late


def aggregate(readings: DataFrame, size: str, slide: str = None, watermark: str = WATERMARK) -> DataFrame:
    w = F.window("event_time", size, slide) if slide else F.window("event_time", size)
    return (
        readings.withWatermark("event_time", watermark)
        .groupBy(w.alias("w"), "patient_id", "unit", "vital")
        .agg(
            F.count("*").alias("readings"),
            F.round(F.avg("value"), 2).alias("avg_value"),
            F.min("value").alias("min_value"),
            F.max("value").alias("max_value"),
            F.round(F.stddev_samp("value"), 2).alias("stddev_value"),
            F.sum((F.col("lag_seconds") > LATE_AFTER_S).cast("int")).alias("late_readings"),
        )
        .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                "patient_id", "unit", "vital", "readings", "avg_value", "min_value", "max_value",
                "stddev_value", "late_readings", F.current_timestamp().alias("computed_at"))
    )


def read_readings(spark: SparkSession, loc: Locations) -> DataFrame:
    return spark.readStream.format("delta").load(loc.table("readings"))


def start_windows(spark: SparkSession, loc: Locations, available_now=False, every="30 seconds"):
    readings = read_readings(spark, loc)

    def sink(df, name):
        w = (df.writeStream.format("delta").outputMode("append")
             .option("checkpointLocation", loc.checkpoint(name))
             .queryName(name))
        w = w.trigger(availableNow=True) if available_now else w.trigger(processingTime=every)
        return w.start(loc.table(name))

    return [
        sink(aggregate(readings, "1 minute"), "vitals_1min"),
        sink(aggregate(readings, "5 minutes", "1 minute"), "vitals_5min"),
    ]
