"""Load the original workbook into a separate PostgreSQL schema and reconcile it."""
import argparse
import os
from datetime import date
from pathlib import Path

from psycopg.conninfo import make_conninfo

from retail.pipeline import connect, initialize, run
from retail.reconcile import reconcile
from retail.source import split_workbook


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("workbook", type=Path)
    parser.add_argument("--root", type=Path, default=Path("data/uci"))
    args = parser.parse_args()
    split_workbook(args.workbook, args.root)
    with connect() as conn:
        conn.execute("CREATE SCHEMA IF NOT EXISTS uci")
    dsn = make_conninfo(os.environ["WAREHOUSE_DSN"], options="-csearch_path=uci")
    with connect(dsn) as conn:
        initialize(conn)
        for p in sorted(args.root.glob("????-??-??/v1.json")):
            day = date.fromisoformat(p.parent.name)
            run(day, args.root, manifest=p, dsn=dsn)
        reconcile(conn, args.workbook)


if __name__ == "__main__":
    main()
