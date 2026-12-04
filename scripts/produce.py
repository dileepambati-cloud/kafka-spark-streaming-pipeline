"""
Send simulated bedside-monitor readings to Kafka.

    docker compose up -d
    python scripts/produce.py --minutes 30                    # 30 simulated minutes, as fast as possible
    python scripts/produce.py --minutes 60 --realtime --speed 10   # 10x real time, for watching windows fill
    python scripts/produce.py --minutes 5 --dry-run > sample.jsonl  # no Kafka, write JSON lines
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from vitals_stream.producer import ensure_topics, make_producer, stream  # noqa: E402
from vitals_stream.simulator import Problems, Simulator  # noqa: E402


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--topic", default="vitals.raw")
    ap.add_argument("--patients", type=int, default=20)
    ap.add_argument("--minutes", type=float, default=10)
    ap.add_argument("--interval", type=int, default=15, help="seconds between readings per device")
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--late-pct", type=float, default=3.0)
    ap.add_argument("--duplicate-pct", type=float, default=2.0)
    ap.add_argument("--bad-pct", type=float, default=0.5)
    ap.add_argument("--realtime", action="store_true", help="sleep between ticks")
    ap.add_argument("--speed", type=float, default=1.0, help="with --realtime: 10 = ten times faster")
    ap.add_argument("--dry-run", action="store_true", help="print JSON lines instead of sending")
    args = ap.parse_args(argv)

    sim = Simulator(patients=args.patients, interval_s=args.interval, seed=args.seed,
                    problems=Problems(late_pct=args.late_pct, duplicate_pct=args.duplicate_pct,
                                      bad_pct=args.bad_pct))
    if args.dry_run:
        for _, msg in sim.run(args.minutes) + sim.flush():
            print(msg)
        return

    created = ensure_topics(args.bootstrap)
    if created:
        print(f"created topics: {', '.join(created)}", file=sys.stderr)

    def progress(n, total, size, stats):
        if n % 20 == 0 or n == total:
            print(f"tick {n}/{total}  sent {stats.delivered}  failed {stats.failed}", file=sys.stderr)

    stats = stream(sim, make_producer(args.bootstrap), args.topic, args.minutes,
                   realtime=args.realtime, speed=args.speed, on_tick=progress)
    print(f"done: {stats.delivered} delivered, {stats.failed} failed", file=sys.stderr)
    if stats.failed:
        print("\n".join(stats.errors), file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
