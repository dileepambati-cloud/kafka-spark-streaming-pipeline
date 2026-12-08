"""
Print alerts from the vitals.alerts topic as they arrive - what a nurse station screen would show.

    python scripts/watch_alerts.py                  # new alerts only
    python scripts/watch_alerts.py --from-start     # everything on the topic

A replayed Spark batch can re-send an alert (Kafka writes are at-least-once), so this
skips any alert_id it has already shown.
"""
import argparse
import json
import uuid

ICON = {"critical": "!!", "warning": " !"}


def fmt(a):
    arrow = "above" if a["direction"] == "high" else "below"
    return (f"{ICON.get(a['severity'], '  ')} {a['event_time'][:19]}  {a['patient_id']} ({a['unit']})  "
            f"{a['vital']} {a['value']}  {arrow} {a['threshold']}  [{a['severity']}]")


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--topic", default="vitals.alerts")
    ap.add_argument("--from-start", action="store_true")
    args = ap.parse_args(argv)

    from confluent_kafka import Consumer
    c = Consumer({
        "bootstrap.servers": args.bootstrap,
        "group.id": f"alert-watch-{uuid.uuid4().hex[:6]}",
        "auto.offset.reset": "earliest" if args.from_start else "latest",
    })
    c.subscribe([args.topic])
    seen = set()
    try:
        while True:
            m = c.poll(1.0)
            if m is None or m.error():
                continue
            a = json.loads(m.value())
            if a["alert_id"] in seen:
                continue
            seen.add(a["alert_id"])
            print(fmt(a), flush=True)
    except KeyboardInterrupt:
        pass
    finally:
        c.close()


if __name__ == "__main__":
    main()
