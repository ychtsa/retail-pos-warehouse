import json
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
from threading import Event
from time import monotonic, sleep

import psycopg
import pytest
from psycopg.conninfo import make_conninfo

from retail.pipeline import connect, disposition, lock_day, prune, run
from retail.source import COLUMNS, fixture, write_snapshot

DAY = date(2010, 12, 1)
NEXT = DAY + timedelta(days=1)


def state(conn, day=DAY):
    facts = conn.execute("""SELECT invoice_no,amount FROM fact_sales WHERE business_date=%s
                            ORDER BY line_no""", (day,)).fetchall()
    summary = conn.execute("""SELECT stock_code,line_count,sales,cancellations,adjustments,net
                              FROM daily_product_sales WHERE business_date=%s ORDER BY stock_code""",
                           (day,)).fetchall()
    revision = conn.execute("SELECT revision FROM published_days WHERE business_date=%s", (day,)).fetchone()
    return facts, summary, revision


V1 = ([("100", 20), ("101", 30), ("C100", -10)], [("A", 2, 20, -10, 0, 10), ("B", 1, 30, 0, 0, 30)], (1,))
V2 = ([("100", 20), ("C100", -10)], [("A", 2, 20, -10, 0, 10)], (2,))


def test_revisions_noop_and_other_day(tmp_path, dsn):
    v1 = fixture(tmp_path, DAY, 1)
    fixture(tmp_path, NEXT, 1, neighbor=True)
    run(NEXT, tmp_path, dsn=dsn)
    with connect(dsn) as conn:
        neighbor = state(conn, NEXT)
        assert run(DAY, tmp_path, dsn=dsn) == "published"
        assert run(DAY, tmp_path, dsn=dsn) == "noop"
        assert state(conn) == V1
        assert conn.execute("SELECT count(*) FROM fact_sales WHERE customer_id='Unknown'").fetchone()[0] == 3
        fixture(tmp_path, DAY, 2)
        assert run(DAY, tmp_path, dsn=dsn) == "published"
        assert run(DAY, tmp_path, dsn=dsn, manifest=v1) == "stale"
        assert state(conn) == V2
        assert state(conn, NEXT) == neighbor
        assert conn.execute("SELECT count(*) FROM staging_sales").fetchone() == (0,)


def test_missing_then_explicit_empty(tmp_path, dsn):
    with pytest.raises(FileNotFoundError):
        run(DAY, tmp_path, dsn=dsn)
    with connect(dsn) as conn:
        assert state(conn) == ([], [], None)
        assert conn.execute("SELECT status FROM pipeline_runs").fetchone() == ("failed",)
        fixture(tmp_path, DAY, 1)
        run(DAY, tmp_path, dsn=dsn)
        write_snapshot(tmp_path, DAY, 2, [])
        run(DAY, tmp_path, dsn=dsn)
        assert state(conn) == ([], [], (2,))


@pytest.mark.parametrize("fault", ["header", "row_count", "checksum", "revision_hash", "date", "price"])
def test_invalid_revision(tmp_path, dsn, fault):
    fixture(tmp_path, DAY, 1)
    run(DAY, tmp_path, dsn=dsn)
    revision = 1 if fault == "revision_hash" else 2
    row = ["100", "A", "", 1, str(NEXT if fault == "date" else DAY),
           "NaN" if fault == "price" else "8", "", "UK"]
    columns = COLUMNS[:-1] if fault == "header" else COLUMNS
    path = write_snapshot(tmp_path / "incoming", DAY, revision, [row], columns)
    if fault in ("row_count", "checksum"):
        meta = json.loads(path.read_text())
        meta.update({"row_count": 3} if fault == "row_count" else {"sha256": "0" * 64})
        path.write_text(json.dumps(meta))
    with pytest.raises(ValueError):
        run(DAY, tmp_path, manifest=path, dsn=dsn)
    with connect(dsn) as conn:
        assert state(conn) == V1
        assert conn.execute("SELECT error,output_rows FROM pipeline_runs WHERE status='failed'").fetchone()[0]
        assert conn.execute("SELECT count(*) FROM rejected_rows").fetchone()[0] == int(fault in ("date","price"))


def test_rollback_and_retry(tmp_path, dsn):
    fixture(tmp_path, DAY, 1)
    run(DAY, tmp_path, dsn=dsn)
    fixture(tmp_path, DAY, 2)
    with connect(dsn) as conn:
        conn.execute("""CREATE FUNCTION interrupt_publish() RETURNS trigger LANGUAGE plpgsql AS
                        $$ BEGIN RAISE EXCEPTION 'injected insert failure'; END $$""")
        conn.execute("""CREATE TRIGGER fail_insert BEFORE INSERT ON fact_sales
                        FOR EACH STATEMENT EXECUTE FUNCTION interrupt_publish()""")
        phases = []
        with pytest.raises(psycopg.errors.RaiseException, match="injected"):
            run(DAY, tmp_path, dsn=dsn, checkpoint=phases.append)
        assert "after_delete" in phases
        assert state(conn) == V1
        assert conn.execute("SELECT count(*) FROM staging_sales").fetchone() == (2,)
        conn.execute("DROP TRIGGER fail_insert ON fact_sales")
        assert run(DAY, tmp_path, dsn=dsn) == "published"
        assert state(conn) == V2
        assert conn.execute("SELECT count(DISTINCT attempt_id) FROM pipeline_runs").fetchone() == (3,)
        prune(conn)
        assert conn.execute("SELECT count(*) FROM staging_sales").fetchone() == (2,)
        conn.execute("UPDATE pipeline_runs SET finished_at=now()-interval '8 days' WHERE status='failed'")
        prune(conn)
        assert conn.execute("SELECT count(*) FROM staging_sales").fetchone() == (0,)


def test_existing_control_is_locked(dsn):
    with connect(dsn) as a, connect(dsn) as b:
        a.execute("INSERT INTO published_days(business_date) VALUES (%s)", (DAY,))
        with a.transaction():
            assert lock_day(a, DAY, lambda _: None) is None
            with pytest.raises(psycopg.errors.LockNotAvailable):
                b.execute("SELECT revision FROM published_days WHERE business_date=%s FOR UPDATE NOWAIT", (DAY,))


def wait_for_block(conn, label, statement):
    deadline = monotonic() + 10
    while monotonic() < deadline:
        rows = conn.execute("""SELECT query FROM pg_stat_activity WHERE application_name=%s
                               AND cardinality(pg_blocking_pids(pid)) > 0""", (label,)).fetchall()
        if any(statement in query for query, in rows):
            return
        sleep(0.02)
    pytest.fail(f"No blocked {statement} observed for {label}")


@pytest.mark.parametrize("first_publish", [True, False], ids=["first_insert", "locked_revision_read"])
def test_concurrent_publish(tmp_path, dsn, first_publish):
    if not first_publish:
        with connect(dsn) as conn:
            conn.execute("INSERT INTO published_days (business_date) VALUES (%s)", (DAY,))
    old = fixture(tmp_path, DAY, 1)
    new = fixture(tmp_path, DAY, 2)
    paused, release = Event(), Event()
    label = "contender_" + tmp_path.name[-24:]
    phase_to_pause = "control_inserted" if first_publish else "control_locked"

    def hold(phase):
        if phase == phase_to_pause:
            paused.set()
            assert release.wait(20)

    with connect(dsn) as observer, ThreadPoolExecutor(2) as pool:
        newer = pool.submit(run, DAY, tmp_path, manifest=new, dsn=dsn, checkpoint=hold)
        try:
            assert paused.wait(10)
            older = pool.submit(run, DAY, tmp_path, manifest=old, dsn=make_conninfo(dsn, application_name=label))
            wait_for_block(observer, label, "INSERT INTO published_days" if first_publish else "FOR UPDATE")
            assert state(observer) == ([], [], None if first_publish else (None,))
        finally:
            release.set()
        assert newer.result() == "published"
        assert older.result() == "stale"
        assert state(observer) == V2
        assert observer.execute("SELECT status FROM pipeline_runs WHERE revision=1 ORDER BY started_at DESC LIMIT 1").fetchone() == ("stale",)


def test_negative_adjustments_and_duplicate_lines(tmp_path, dsn):
    line = ("500", "FEE", "fee", 1, str(DAY), "-0.125", "", "UK")
    write_snapshot(tmp_path, DAY, 1, [line, line])
    run(DAY, tmp_path, dsn=dsn)
    with connect(dsn) as conn:
        assert state(conn)[1] == [("FEE", 2, 0, 0, -0.25, -0.25)]


def test_old_revision_decision():
    assert disposition(2, 1) == "stale"


def test_parallel_dates_share_dimensions(tmp_path, dsn):
    for day in (DAY, NEXT):
        fixture(tmp_path, day, 1)
    with ThreadPoolExecutor(2) as pool:
        assert list(pool.map(lambda day: run(day, tmp_path, dsn=dsn), (DAY, NEXT))) == ["published"] * 2
    with connect(dsn) as conn:
        assert state(conn) == state(conn, NEXT) == V1
        assert conn.execute("SELECT count(*) FROM dim_product").fetchone() == (2,)


def test_uncommitted_replacement_invisible_to_reader(tmp_path, dsn):
    fixture(tmp_path, DAY, 1)
    run(DAY, tmp_path, dsn=dsn)
    fixture(tmp_path, DAY, 2)
    seen = []
    with connect(dsn) as observer:
        def inspect(phase):
            if phase in ("after_delete", "before_commit"):
                seen.append(state(observer))

        run(DAY, tmp_path, dsn=dsn, checkpoint=inspect)
        assert seen == [V1, V1]
        assert state(observer) == V2
