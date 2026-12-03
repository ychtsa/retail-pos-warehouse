"""Run inside the demo Airflow service. Leave input, audit and Dag runs available."""
import argparse
import os
import subprocess
import time
from datetime import date, timedelta
from pathlib import Path

import psycopg

from retail.pipeline import connect, run
from retail.source import fixture, write_snapshot


def wait_for(read, label, timeout=240):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        value = read()
        if value:
            return value
        time.sleep(1)
    raise RuntimeError(f"Timed out waiting for {label}")


def backfill(meta, day, behavior, expected):
    wait_for(lambda: meta.execute("""SELECT NOT EXISTS (SELECT 1 FROM backfill
             WHERE dag_id='retail_daily' AND completed_at IS NULL)""").fetchone()[0], "prior backfill closure")
    last, = meta.execute("SELECT coalesce(max(id),0) FROM backfill WHERE dag_id='retail_daily'").fetchone()
    subprocess.run(["airflow", "backfill", "create", "--dag-id", "retail_daily",
                    "--from-date", str(day), "--to-date", str(day),
                    "--reprocess-behavior", behavior], check=True)
    def terminal():
        return meta.execute("""SELECT state FROM dag_run WHERE dag_id='retail_daily' AND backfill_id>%s
                               AND logical_date=%s AND state IN ('success','failed')
                               ORDER BY id DESC LIMIT 1""", (last, f"{day}T00:00:00Z")).fetchone()
    state, = wait_for(terminal, f"{day} {behavior}")
    if state != expected:
        raise RuntimeError(f"{day}: expected {expected}, got {state}")
    print(day, behavior, state, flush=True)


def check(conn, day, expected):
    row = conn.execute("""SELECT revision,(SELECT count(*) FROM fact_sales WHERE business_date=p.business_date),
        (SELECT sum(amount) FROM fact_sales WHERE business_date=p.business_date),
        (SELECT sum(net) FROM daily_product_sales WHERE business_date=p.business_date)
        FROM published_days p WHERE business_date=%s""", (day,)).fetchone()
    if row != expected:
        raise RuntimeError(f"{day}: expected {expected}, got {row}")
    print(f"{day} revision, lines, fact net, mart net = {row}", flush=True)


def demo(day):
    root = Path(os.environ["SNAPSHOT_ROOT"])
    meta_dsn = os.environ["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"].replace("+psycopg2", "")
    with psycopg.connect(meta_dsn, autocommit=True) as meta, connect() as db:
        wait_for(lambda: meta.execute("SELECT to_regclass('dag')").fetchone()[0], "metadata migration")
        wait_for(lambda: meta.execute("SELECT 1 FROM dag WHERE dag_id='retail_daily'").fetchone(),
                 "DAG registration")

        def available(start):
            pair = (start, start + timedelta(days=1))
            return not any((root / str(d)).exists() for d in pair) and not db.execute(
                "SELECT 1 FROM pipeline_runs WHERE business_date IN (%s,%s) LIMIT 1", pair
            ).fetchone()

        if day is None:
            day = date(2010, 12, 1)
            while day < date(2011, 12, 8) and not available(day):
                day += timedelta(days=1)
        if day >= date(2011, 12, 8) or not available(day):
            raise ValueError("The demo requires two unused consecutive dates in the source calendar.")
        neighbor = day + timedelta(days=1)
        subprocess.run(["airflow", "dags", "unpause", "retail_daily"], check=True)
        fixture(root, neighbor, 1, neighbor=True)
        backfill(meta, neighbor, "none", "success")
        check(db, neighbor, (1, 1, 20, 20))
        backfill(meta, day, "none", "failed")
        check(db, day, None)
        error = db.execute("SELECT error FROM pipeline_runs WHERE business_date=%s ORDER BY started_at DESC LIMIT 1",
                           (day,)).fetchone()
        if not error or "No snapshot" not in error[0]:
            raise RuntimeError(f"Unexpected failure reason: {error}")
        fixture(root, day, 1)
        backfill(meta, day, "failed", "success")
        check(db, day, (1, 3, 40, 40))
        fixture(root, day, 2)
        backfill(meta, day, "completed", "success")
        check(db, day, (2, 2, 10, 10))

        # Inject an application failure after both DELETEs in the real transaction.
        path = write_snapshot(root.parent / "fault-injection", day, 3, [])
        def interrupt(phase):
            if phase == "after_delete":
                raise InterruptedError("demo failure after DELETE")
        try:
            run(day, root, manifest=path, checkpoint=interrupt)
        except InterruptedError:
            pass
        else:
            raise AssertionError("Expected the publish to abort")
        check(db, day, (2, 2, 10, 10))
        check(db, neighbor, (1, 1, 20, 20))


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--day", type=date.fromisoformat)
    args = p.parse_args()
    if args.day and not date(2010,12,1) <= args.day < date(2011,12,8):
        p.error("Choose an unused pair of days inside the demo calendar")
    demo(args.day)
