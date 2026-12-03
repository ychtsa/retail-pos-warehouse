import argparse
import os
from datetime import date
from pathlib import Path

from .pipeline import connect, initialize, prune, run
from .source import fixture, split_workbook


def main():
    parser = argparse.ArgumentParser(description="Retail POS daily snapshot warehouse")
    parser.add_argument("--root", type=Path, default=Path(os.getenv("SNAPSHOT_ROOT", "data/inbox")))
    commands = parser.add_subparsers(dest="cmd", required=True)
    commands.add_parser("init")
    commands.add_parser("prune")
    commands.add_parser("load-all")
    commands.add_parser("split").add_argument("workbook", type=Path)
    commands.add_parser("reconcile").add_argument("workbook", type=Path)
    load = commands.add_parser("load")
    load.add_argument("day", type=date.fromisoformat)
    load.add_argument("--manifest", type=Path)
    gen = commands.add_parser("fixture")
    gen.add_argument("day", type=date.fromisoformat)
    gen.add_argument("revision", type=int, choices=(1, 2))
    gen.add_argument("--neighbor", action="store_true")
    args = parser.parse_args()
    if args.cmd == "split":
        split_workbook(args.workbook, args.root)
    elif args.cmd == "fixture":
        print(fixture(args.root, args.day, args.revision, args.neighbor))
    elif args.cmd == "load":
        print(run(args.day, args.root, manifest=args.manifest))
    elif args.cmd == "load-all":
        for folder in sorted(args.root.iterdir()):
            if folder.is_dir():
                day = date.fromisoformat(folder.name)
                print(day, run(day, args.root))
    else:
        with connect() as conn:
            if args.cmd == "reconcile":
                from .reconcile import reconcile
                reconcile(conn, args.workbook)
            elif args.cmd == "init":
                initialize(conn)
            else:
                prune(conn)


if __name__ == "__main__":
    main()
