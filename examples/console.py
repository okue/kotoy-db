"""Start a local account and its web console, then stop, freeze and restart members from the prompt.

    ./gradlew :server:installDist
    PYTHONPATH=python python3 examples/console.py                         # tokyo + osaka, three members each
    PYTHONPATH=python python3 examples/console.py --standalone            # one region, one member
    PYTHONPATH=python python3 examples/console.py --regions tokyo,osaka,virginia --partitions 2
    PYTHONPATH=python python3 examples/console.py --dir ./kotoy-data      # keep the data; reopen it later

Commands at the prompt:
    stop REGION MEMBER      kill the member process, like a crash. Its data stays.
    start REGION MEMBER     start it again
    pause REGION MEMBER     freeze it with SIGSTOP, like a long GC pause or a lost network
    resume REGION MEMBER    let it run again (SIGCONT)
    seed [N]                write N sample orders through the write region
    quit
"""
import argparse
import random
import tempfile

from kotoydb import KotoyError, LocalAccount

RTT = {"tokyo/osaka": 10, "tokyo/virginia": 150, "osaka/virginia": 160}


def seed(account, count):
    with account.client(account.spec["writeRegion"]) as client:
        orders = client.container("orders")
        for i in range(count):
            customer = f"c{random.randint(1, 5)}"
            orders.upsert_item({"id": f"o{random.randint(1, 50)}", "customerId": customer,
                                "total": random.randint(1, 100), "status": random.choice(["new", "paid", "shipped"])})
    print(f"wrote {count} orders")


def repl(account):
    actions = {
        "stop": account.stop_node,
        "start": account.start_node,
        "pause": account.pause_node,
        "resume": account.resume_node,
    }
    while True:
        try:
            words = input("kotoy> ").split()
        except (EOFError, KeyboardInterrupt):
            print()
            return
        if not words:
            continue
        command, args = words[0], words[1:]
        try:
            if command == "quit":
                return
            if command == "seed":
                seed(account, int(args[0]) if args else 20)
            elif command in actions and len(args) == 2:
                region, member = args[0], int(args[1])
                if region not in account.regions or not 1 <= member <= account.members:
                    raise ValueError(f"expected a region in {account.regions} and a member from 1 to {account.members}")
                actions[command](region, member)
                print(f"{command}: {region} n{member}")
            else:
                print(__doc__.split("Commands at the prompt:")[1].rstrip())
        except (ValueError, KotoyError) as e:
            print(f"error: {e}")


def main():
    parser = argparse.ArgumentParser(description="Run a local kotoy-db account with its web console.")
    parser.add_argument("--standalone", action="store_true", help="one region with one member")
    parser.add_argument("--regions", default="tokyo,osaka")
    parser.add_argument("--partitions", type=int, default=2)
    parser.add_argument("--consistency", default="session")
    parser.add_argument("--port", type=int, default=0, help="console port; 0 picks a free one")
    parser.add_argument("--dir", help="data directory; a temporary one by default")
    args = parser.parse_args()
    regions = ("local",) if args.standalone else tuple(args.regions.split(","))
    rtt = {pair: ms for pair, ms in RTT.items() if set(pair.split("/")) <= set(regions)}
    with tempfile.TemporaryDirectory(prefix="kotoy-") as scratch:
        directory = args.dir or scratch
        account = LocalAccount(directory, regions=regions, members=1 if args.standalone else 3,
                               partitions=1 if args.standalone else args.partitions,
                               consistency=args.consistency, rtt_ms=rtt)
        print("starting", ", ".join(f"{r} x{account.members}" for r in account.regions), "...")
        with account:
            print(f"console: {account.console(args.port)}")
            print(f"data:    {directory}")
            print("type 'seed' to write sample orders, 'stop tokyo 1' to crash a member, 'quit' to end")
            repl(account)


if __name__ == "__main__":
    main()
