"""Validate, stage and atomically replace one business day's snapshot."""
import csv
import hashlib
import io
import json
import os
import re
from datetime import datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from uuid import uuid4

import psycopg
from psycopg.types.json import Jsonb

from .source import COLUMNS, latest


def connect(dsn=None):
    conn = psycopg.connect(dsn or os.environ["WAREHOUSE_DSN"], autocommit=True)
    conn.isolation_level = psycopg.IsolationLevel.READ_COMMITTED
    return conn


def initialize(conn):
    conn.execute(Path(__file__).with_name("schema.sql").read_text())


def parse_row(row, day):
    if None in row or None in row.values():
        raise ValueError("Wrong number of fields")
    stamp = datetime.fromisoformat(row["InvoiceDate"])
    if stamp.tzinfo or stamp.date() != day:
        raise ValueError("InvoiceDate outside local business day")
    quantity = int(row["Quantity"])
    if not -(2**31) <= quantity < 2**31:
        raise ValueError("Quantity out of range")
    price = Decimal(row["UnitPrice"])
    if not price.is_finite() or abs(price.adjusted()) > 1000:
        raise ValueError("Invalid unit price")
    invoice, stock, country = (row[k].strip() for k in ("InvoiceNo", "StockCode", "Country"))
    customer = row["CustomerID"].strip()
    if not all((invoice, stock, country)) or (customer and not customer.isascii()) or (customer and not customer.isdigit()):
        raise ValueError("Invalid invoice, product, country or customer identifier")
    if any("\x00" in value for value in row.values()):
        raise ValueError("NUL in text field")
    return invoice, stock, row["Description"], quantity, stamp, price, customer or "Unknown", country


def stage(conn, attempt, day, path):
    meta = json.loads(path.read_text())
    version, digest, count = (meta[k] for k in ("revision", "sha256", "row_count"))
    if (meta["business_date"] != str(day) or type(version) is not int or not 1 <= version < 2**31
            or type(count) is not int or count < 0 or not re.fullmatch("[a-f0-9]{64}", digest)
            or path.name != f"v{version}.json" or meta["file"] != f"v{version}.csv"):
        raise ValueError("Invalid manifest metadata")
    conn.execute("UPDATE pipeline_runs SET revision=%s, sha256=%s WHERE attempt_id=%s",
                 (version, digest, attempt))
    payload = (path.parent / meta["file"]).read_bytes()
    if hashlib.sha256(payload).hexdigest() != digest:
        raise ValueError("SHA-256 mismatch")
    records = csv.DictReader(io.StringIO(payload.decode("utf-8-sig"), newline=""), strict=True)
    if sorted(records.fieldnames or []) != sorted(COLUMNS):
        raise ValueError("Invalid CSV header")
    valid, rejected = [], []
    for number, row in enumerate(records, 1):
        try:
            valid.append((attempt, number, *parse_row(row, day)))
        except (ValueError, InvalidOperation) as exc:
            # Store the representation as text in JSON to preserve malformed fields including NUL.
            rejected.append((attempt, number, Jsonb(json.dumps(row)), str(exc)))
    actual = len(valid) + len(rejected)
    with conn.transaction():
        conn.execute("UPDATE pipeline_runs SET input_rows=%s WHERE attempt_id=%s", (actual, attempt))
        with conn.cursor() as cur:
            cur.executemany("INSERT INTO rejected_rows VALUES (%s,%s,%s,%s)", rejected)
            with cur.copy("COPY staging_sales FROM STDIN") as stream:
                for values in valid:
                    stream.write_row(values)
    if actual != count or rejected:
        raise ValueError(f"Manifest expects {count} rows, read {actual}, rejected {len(rejected)}")
    with conn.transaction():
        conn.execute("INSERT INTO file_versions VALUES (%s,%s,%s) ON CONFLICT DO NOTHING",
                     (day, version, digest))
        registered, = conn.execute(
            "SELECT sha256 FROM file_versions WHERE business_date=%s AND revision=%s",
            (day, version)).fetchone()
        if digest != registered:
            raise ValueError("Revision already accepted with a different hash")
    return version


def prepare_dimensions(conn, attempt, day):
    with conn.transaction():
        conn.execute("""INSERT INTO dim_date SELECT d, extract(isodow FROM d), date_trunc('month',d)
                        FROM (VALUES (%s::date)) AS days(d) ON CONFLICT DO NOTHING""", (day,))
        for table, key in (("dim_product", "stock_code"), ("dim_customer", "customer_id")):
            conn.execute(f"""INSERT INTO {table} SELECT DISTINCT {key} FROM staging_sales
                             WHERE attempt_id=%s ORDER BY {key} ON CONFLICT DO NOTHING""", (attempt,))


def lock_day(conn, day, checkpoint):
    conn.execute("INSERT INTO published_days (business_date) VALUES (%s) ON CONFLICT DO NOTHING", (day,))
    checkpoint("control_inserted")
    revision, = conn.execute(
        "SELECT revision FROM published_days WHERE business_date=%s FOR UPDATE", (day,)).fetchone()
    return revision


def disposition(current, incoming):
    if current is None or incoming > current:
        return "published"
    return "noop" if current == incoming else "stale"


def publish(conn, attempt, day, version, checkpoint):
    with conn.transaction():
        current = lock_day(conn, day, checkpoint)
        checkpoint("control_locked")
        status = disposition(current, version)
        count = 0
        if status == "published":
            conn.execute("DELETE FROM daily_product_sales WHERE business_date=%s", (day,))
            conn.execute("DELETE FROM fact_sales WHERE business_date=%s", (day,))
            checkpoint("after_delete")
            count = conn.execute("""
                INSERT INTO fact_sales (business_date,line_no,invoice_no,stock_code,description,
                    quantity,invoice_time,unit_price,customer_id,country)
                SELECT %s,line_no,invoice_no,stock_code,description,quantity,invoice_time,unit_price,
                    customer_id,country FROM staging_sales WHERE attempt_id=%s""", (day, attempt)).rowcount
            conn.execute("""
                INSERT INTO daily_product_sales
                SELECT business_date,stock_code,count(*),
                    sum(CASE WHEN NOT cancelled AND amount >= 0 THEN amount ELSE 0 END),
                    sum(CASE WHEN cancelled THEN amount ELSE 0 END),
                    sum(CASE WHEN NOT cancelled AND amount < 0 THEN amount ELSE 0 END),sum(amount)
                FROM (SELECT *, upper(left(invoice_no,1))='C' AS cancelled FROM fact_sales
                      WHERE business_date=%s) AS lines GROUP BY business_date,stock_code""", (day,))
            conn.execute("UPDATE published_days SET revision=%s WHERE business_date=%s", (version, day))
        conn.execute("""UPDATE pipeline_runs SET status=%s, output_rows=%s, finished_at=now()
                        WHERE attempt_id=%s""", (status, count, attempt))
        conn.execute("DELETE FROM staging_sales WHERE attempt_id=%s", (attempt,))
        checkpoint("before_commit")
    return status


def run(day, root, *, manifest=None, dag_run_id=None, dsn=None, checkpoint=lambda phase: None):
    attempt = uuid4()
    with connect(dsn) as conn:
        conn.execute("INSERT INTO pipeline_runs (attempt_id,dag_run_id,business_date,status) VALUES (%s,%s,%s,'running')",
                     (attempt, dag_run_id, day))
        try:
            version = stage(conn, attempt, day, Path(manifest) if manifest else latest(root, day))
            prepare_dimensions(conn, attempt, day)
            checkpoint("staged")
            return publish(conn, attempt, day, version, checkpoint)
        except Exception as exc:
            # A failed publish transaction has rolled back before this new transaction starts.
            conn.execute("""UPDATE pipeline_runs SET status='failed', error=%s, output_rows=0,
                            finished_at=now() WHERE attempt_id=%s""", (str(exc)[:4000], attempt))
            raise


def prune(conn):
    with conn.transaction():
        for table in ("staging_sales", "rejected_rows"):
            conn.execute(f"""DELETE FROM {table} s USING pipeline_runs r
                             WHERE r.attempt_id=s.attempt_id AND r.status='failed'
                             AND r.finished_at < now() - interval '7 days'""")
