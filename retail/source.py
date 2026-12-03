"""Daily CSV snapshots. A manifest is the last file exposed to consumers."""
import csv
import hashlib
import io
import json
import os
import re
import tempfile
from datetime import date, datetime, timedelta
from pathlib import Path

COLUMNS = ("InvoiceNo", "StockCode", "Description", "Quantity", "InvoiceDate",
           "UnitPrice", "CustomerID", "Country")


def expose(path, payload):
    """Create an immutable name atomically, accepting identical retries."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as tmp:
        try:
            tmp.write(payload)
            tmp.flush()
            os.link(tmp.name, path)
        except FileExistsError:
            if path.read_bytes() != payload:
                raise ValueError(f"Conflicting contents at {path}")
        finally:
            os.unlink(tmp.name)


def write_snapshot(root, day, revision, rows, columns=COLUMNS):
    folder = Path(root) / str(day)
    stream = io.StringIO(newline="")
    writer = csv.writer(stream)
    writer.writerow(columns)
    count = 0
    for row in rows:
        writer.writerow(row)
        count += 1
    payload = stream.getvalue().encode()
    name = f"v{revision}.csv"
    expose(folder / name, payload)
    manifest = dict(business_date=str(day), revision=revision, file=name,
                    row_count=count, sha256=hashlib.sha256(payload).hexdigest())
    path = folder / f"v{revision}.json"
    expose(path, (json.dumps(manifest) + "\n").encode())
    return path


def latest(root, day):
    folder = Path(root) / str(day)
    candidates = [(int(p.stem[1:]), p) for p in folder.glob("v*.json")
                  if re.fullmatch(r"v[1-9][0-9]*", p.stem)]
    if not candidates:
        raise FileNotFoundError(f"No snapshot for {day} in {folder}")
    return max(candidates)[1]


def fixture(root, day, revision, neighbor=False):
    rows = [("100", "A", "Mug", 2, f"{day} 09:00", "10", "", "UK"),
            ("101", "B", "Plate", 3, f"{day} 10:00", "10", "42", "UK"),
            ("C100", "A", "Mug", -1, f"{day} 11:00", "10", "", "UK")]
    if neighbor:
        rows = rows[:1]
    elif revision >= 2:
        del rows[1]
    return write_snapshot(root, day, revision, rows)


def split_workbook(book, root):
    from openpyxl import load_workbook

    workbook = load_workbook(book, read_only=True, data_only=True)
    # The workbook contains out-of-order timestamps. Group by trading date.
    # Spool CSVs to disk to bound memory even for a much larger workbook.
    with tempfile.TemporaryDirectory() as spool:
        handles = {}
        writers = {}
        try:
            records = workbook.active.values
            if tuple(next(records)) != COLUMNS:
                raise ValueError("Unexpected workbook header")
            for row in records:
                stamp = row[4]
                if not isinstance(stamp, datetime):
                    raise ValueError(f"Invalid invoice timestamp {stamp!r}")
                day = stamp.date()
                if day not in writers:
                    # Limit open descriptors on machines with low ulimit.
                    if len(handles) >= 32:
                        old = next(iter(handles))
                        handles.pop(old).close()
                        del writers[old]
                    handles[day] = (Path(spool) / str(day)).open("a", newline="", encoding="utf8")
                    writers[day] = csv.writer(handles[day])
                writers[day].writerow(row)
        finally:
            for handle in handles.values():
                handle.close()
            workbook.close()
        dates = sorted(date.fromisoformat(p.name) for p in Path(spool).iterdir())
        day = dates[0]
        while day <= dates[-1]:
            part = Path(spool) / str(day)
            if part.exists():
                with part.open(newline="", encoding="utf8") as f:
                    write_snapshot(root, day, 1, csv.reader(f))
            else:
                write_snapshot(root, day, 1, ())
            day += timedelta(days=1)
