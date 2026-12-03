"""Independently cross-check workbook, facts and mart for every day and SKU."""
from collections import defaultdict
from datetime import timedelta
from decimal import Decimal

from openpyxl import load_workbook

from .source import COLUMNS


def reconcile(conn, source):
    workbook = load_workbook(source, read_only=True, data_only=True)
    totals = defaultdict(lambda: [0, Decimal(0), Decimal(0), Decimal(0), Decimal(0)])
    try:
        rows = workbook.active.values
        if tuple(next(rows)) != COLUMNS:
            raise ValueError("Unexpected workbook header")
        for invoice, product, _, qty, stamp, price, _, _ in rows:
            values = totals[stamp.date(), str(product).strip()]
            amount = Decimal(str(price)) * qty
            bucket = 2 if str(invoice).upper().startswith("C") else (3 if amount < 0 else 1)
            values[0] += 1
            values[bucket] += amount
            values[4] += amount
    finally:
        workbook.close()
    first = min(d for d, _ in totals)
    last = max(d for d, _ in totals)
    queries = {
        "fact_sales": """SELECT business_date,stock_code,count(*),
            sum(CASE WHEN invoice_no NOT ILIKE 'C%' AND amount>=0 THEN amount ELSE 0 END),
            sum(CASE WHEN invoice_no ILIKE 'C%' THEN amount ELSE 0 END),
            sum(CASE WHEN invoice_no NOT ILIKE 'C%' AND amount<0 THEN amount ELSE 0 END),sum(amount)
            FROM fact_sales GROUP BY business_date,stock_code""",
        "daily_product_sales": """SELECT business_date,stock_code,line_count,sales,cancellations,adjustments,net
                                  FROM daily_product_sales""",
    }
    with conn.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        for name, query in queries.items():
            observed = {(day, sku): values for day, sku, *values in conn.execute(query)}
            if observed != totals:
                bad = next(k for k in totals.keys() | observed.keys() if observed.get(k) != totals.get(k))
                raise ValueError(f"{name} mismatch at {bad}: {observed.get(bad)} vs source {totals.get(bad)}")
        days = {first + timedelta(days=i) for i in range((last-first).days + 1)}
        published = {day for day, in conn.execute("SELECT business_date FROM published_days WHERE revision IS NOT NULL")}
        if days != published:
            raise ValueError(f"Publication calendar mismatch: {days ^ published}")
    print(f"{len(days)} days, {len(totals)} day/product groups, "
          f"{sum(v[0] for v in totals.values())} lines, GBP {sum(v[4] for v in totals.values()):f} net")
