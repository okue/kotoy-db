"""Jepsen-style run: concurrent clients in every region, faults injected, then a check of the history.

    ./gradlew :server:installDist
    PYTHONPATH=python python3 examples/jepsen.py --consistency strong --nemesis mixed --duration 30
    PYTHONPATH=python python3 examples/jepsen.py --consistency session --nemesis partition --interval 6 --auto-failover 2

The history is saved as JSON lines (--history). --compare also checks it against every other level, which
shows what the chosen level does not promise: an eventual history usually fails the strong checks.
With --auto-failover, cutting off the write region (the partition nemesis) moves its writes to another
region, and the report shows what each failover undid.
"""
import argparse
import tempfile

from kotoydb import LEVELS, LocalAccount
from kotoydb.jepsen import NEMESES, check, format_report, run

RTT = {"tokyo/osaka": 10, "tokyo/virginia": 80, "osaka/virginia": 90}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--consistency", choices=LEVELS, default="strong")
    parser.add_argument("--nemesis", choices=NEMESES, default="mixed")
    parser.add_argument("--duration", type=float, default=30)
    parser.add_argument("--interval", type=float, default=3, help="seconds each fault lasts, and each pause between")
    parser.add_argument("--clients", type=int, default=1, help="clients per region")
    parser.add_argument("--keys", type=int, default=4)
    parser.add_argument("--bound", type=int, default=5, help="bounded staleness K")
    parser.add_argument("--seed", type=int)
    parser.add_argument("--history", help="where to save the history (JSON lines)")
    parser.add_argument("--compare", action="store_true", help="also check the history against the other levels")
    parser.add_argument("--auto-failover", type=float, metavar="SECONDS",
                        help="fail over by itself after the write region has had no leader this long (leases on)")
    args = parser.parse_args()

    with tempfile.TemporaryDirectory() as directory:
        account = LocalAccount(directory, regions=("tokyo", "osaka", "virginia"), partitions=1, rtt_ms=RTT,
                               consistency=args.consistency, bounded_staleness=(args.bound, 30.0),
                               throttle_timeout_ms=2000, strong_timeout_ms=5000, auto_failover=args.auto_failover,
                               faults=True)
        with account:
            history = run(account, duration=args.duration, nemesis=args.nemesis, interval=args.interval,
                          clients_per_region=args.clients, keys=args.keys, seed=args.seed)
    if args.history:
        history.dump(args.history)
    bound = args.bound if args.consistency == "bounded" else None
    faults = [e for e in history.events if e.get("process") == "nemesis"]
    print(f"faults: {[(e['f'], e['value']) for e in faults]}\n")
    report = check(history, args.consistency, bound_versions=bound)
    print(format_report(report))
    if args.compare:
        print("\nThe same history against other levels:")
        print("| level | valid | violations |")
        print("| --- | --- | --- |")
        for level in reversed(LEVELS):
            other = check(history, level, bound_versions=args.bound if level == "bounded" else None)
            found = {name: r["violations"] for name, r in other["checks"].items() if r["required"] and r["violations"]}
            print(f"| {level} | {other['valid']} | {found or '-'} |")
    raise SystemExit(0 if report["valid"] else 1)


if __name__ == "__main__":
    main()
