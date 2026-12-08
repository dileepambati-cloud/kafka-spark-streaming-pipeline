"""
Run the streaming job.

    docker compose up -d
    python scripts/produce.py --minutes 60 --realtime --speed 10 &     # feed in the background
    python scripts/run_stream.py                                       # Kafka -> Delta, runs until Ctrl+C

    python scripts/run_stream.py --once        # process what's in Kafka now, then stop
    python scripts/run_stream.py --source files --path sample/   # replay JSON-lines files, no Kafka

Output goes to ./data/tables/<name> (Delta) with checkpoints in ./data/checkpoints/<name>:
readings, dead_letter, vitals_1min, vitals_5min, alerts. Reading from Kafka, alerts are also
published to the vitals.alerts topic (watch them with scripts/watch_alerts.py).
Stop it any time - the next start continues from the last committed micro-batch.
"""
import argparse
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from vitals_stream.alerts import start_alerts  # noqa: E402
from vitals_stream.ingest import Locations, read_files, read_kafka, run_until_done, start_ingest  # noqa: E402
from vitals_stream.spark import get_spark  # noqa: E402
from vitals_stream.windows import start_windows  # noqa: E402

TABLES = ("readings", "dead_letter", "vitals_1min", "vitals_5min", "alerts")


def wait_for_table(spark, path, queries, timeout=300):
    """The window stage streams from the readings table, which ingest creates on its first batch."""
    from delta.tables import DeltaTable
    deadline = time.monotonic() + timeout
    while not DeltaTable.isDeltaTable(spark, path):
        if time.monotonic() > deadline or any(q.exception() for q in queries):
            raise SystemExit(f"{path} never appeared - is anything arriving on the topic?")
        time.sleep(2)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--source", choices=("kafka", "files"), default="kafka")
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--topic", default="vitals.raw")
    ap.add_argument("--path", help="folder of JSON-lines files (--source files)")
    ap.add_argument("--out", default="data")
    ap.add_argument("--once", action="store_true", help="process what's available, then stop")
    ap.add_argument("--every", default="10 seconds", help="micro-batch interval when running continuously")
    ap.add_argument("--alerts-topic", default="vitals.alerts")
    ap.add_argument("--no-publish", action="store_true", help="write alerts to Delta only, not Kafka")
    args = ap.parse_args(argv)

    spark = get_spark("vitals-stream", with_kafka=args.source == "kafka")
    if args.source == "kafka":
        raw = read_kafka(spark, args.bootstrap, args.topic)
    else:
        if not args.path:
            ap.error("--source files needs --path")
        raw = read_files(spark, args.path)

    loc = Locations(args.out)
    publish_to = None if (args.no_publish or args.source != "kafka") else args.bootstrap

    def downstream(available_now):
        return (start_windows(spark, loc, available_now=available_now)
                + start_alerts(spark, loc, bootstrap=publish_to, topic=args.alerts_topic,
                               available_now=available_now))

    queries = start_ingest(raw, loc, available_now=args.once, every=args.every)
    try:
        if args.once:
            run_until_done(queries)                       # ingest first, then windows over what it wrote
            from delta.tables import DeltaTable
            has_readings = DeltaTable.isDeltaTable(spark, loc.table("readings"))
            queries = downstream(available_now=True) if has_readings else []
        else:
            wait_for_table(spark, loc.table("readings"), queries)
            queries += downstream(available_now=False)
        print(f"running {', '.join(q.name for q in queries)} -> {loc.root}/tables", file=sys.stderr)
        run_until_done(queries)
    except KeyboardInterrupt:
        for q in queries:
            q.stop()
    for name in TABLES:
        try:
            n = spark.read.format("delta").load(loc.table(name)).count()
            print(f"{name}: {n} rows", file=sys.stderr)
        except Exception:                      # table not created yet (no data)
            print(f"{name}: 0 rows", file=sys.stderr)


if __name__ == "__main__":
    main()
