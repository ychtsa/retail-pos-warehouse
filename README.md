# Retail POS Data Warehouse

A retailer sends a corrected daily file after yesterday’s report has been published. The correction removes a £30 line. This Python and PostgreSQL pipeline replaces the day’s invoice detail and product totals together. Airflow schedules the same publisher that the integration tests exercise.

**Verified on the UCI Online Retail workbook:** 541,909 invoice lines across 374 calendar dates. All 280,451 date/product groups reconcile to the source for row count, sales, cancellations, adjustments and net value. Net value across the workbook is **£9,747,747.934** at source precision.

## Run the interview demo

Install Docker with Compose v2 and GNU Make, start Docker, then run from this directory:

```sh
make demo
```

The demo starts PostgreSQL 17 and Airflow 3.4 with LocalExecutor. Open the local Airflow UI at [localhost:8080](http://localhost:8080) and select **retail_daily**. If the port is occupied, use `RETAIL_PORT=8081 make demo`. The stack binds the UI to loopback and grants local demo users admin access.

| Step | What to inspect | Published result |
|---|---|---|
| Seed the following day | One £20 sale provides a control | 1 line, £20 |
| Run the target day with no file | Task retries once, Dag run fails and the attempt records the missing date | No published version |
| Deliver v1, backfill with `failed` | Two sales of £20 and £30, one cancellation of −£10 | 3 lines, £40 |
| Deliver v2, backfill with `completed` | The £30 line and its product total disappear | 2 lines, £10 |
| Interrupt v3 immediately after deleting the day | An independent audit entry records the failure after rollback | v2 still serves £10, following day still serves £20 |

Each demo picks two unused consecutive dates. Backfill completion and database assertions determine success. Access the complete attempt history with:

```sh
docker compose exec db psql -U retail -d warehouse -c \
  "SELECT business_date, revision, status, input_rows, output_rows, error
   FROM pipeline_runs ORDER BY started_at DESC LIMIT 12"
```

`make stop` stops the services and preserves the database. `make up` starts them again.

## Reproduce the full dataset check

```sh
make full
docker compose exec db psql -U retail -d warehouse -c \
  "SELECT count(*) AS lines, sum(amount) AS net_gbp FROM uci.fact_sales"
```

The target downloads Daqing Chen’s **Online Retail** workbook from UCI (CC BY 4.0), spools it into date-specific CSVs, emits an explicit empty snapshot for every calendar gap and loads the `uci` schema. The demo uses `public`. Reconciliation reads the workbook again and compares each day/product group directly with both warehouse tables in a consistent read transaction. The original workbook and generated data live under the ignored `data/` directory. [UCI dataset, citation and license](https://archive.ics.uci.edu/dataset/352/online+retail)

## Snapshot contract

The producer writes `YYYY-MM-DD/vN.csv` first, then atomically exposes `vN.json` in the same directory. A manifest declares the business date, positive integer revision, CSV basename, data row count and SHA-256 of the exact bytes. Each revision supplies the complete day. A header-only CSV with an explicit zero count publishes an empty day. A missing manifest or CSV fails the attempt.

The CLI and DAG select the highest numbered manifest for the date. To replay a specific delivery, use the same core entry point with `--manifest`:

```sh
docker compose exec airflow python -m retail load 2010-12-01 \
  --manifest /opt/retail/data/inbox/2010-12-01/v1.json
```

Use a date and path that exist in the inbox. The demo keeps its deliberately interrupted v3 manifest in a separate fault-injection directory so later scheduled runs still see v2. The DAG derives the business date from `data_interval_start` under an explicit UTC daily `CronDataIntervalTimetable`. Workbook timestamps are local, timezone-free retail timestamps and retain their source calendar date. Scheduling is bounded to the historical dataset. Airflow skips dates whose latest run is already active. Independent publishers can still contend for the same date at the database. [Airflow backfill semantics](https://airflow.apache.org/docs/apache-airflow/3.4.0/core-concepts/backfill.html)

## Validation and atomic publication

1. Create a new audit attempt UUID for every invocation, including a task retry. Record the Airflow run ID when present. Read the CSV once so validation and staging use the bytes that were hashed. Check the header, row count, dates, identifiers, finite prices and integer quantities. Store parseable lines in attempt-specific staging and rejected records with their reasons. Any bad line blocks publication of that day.
2. Register the validated hash for each date/revision in an independent transaction. A subsequent conflicting hash fails. A previously accepted delivery can retry after a publish failure. Register product and customer keys in consistent sorted order before taking the day lock. Independent dates can share these dimensions.
3. Explicitly use PostgreSQL `READ COMMITTED`. Insert the date’s control row with `ON CONFLICT DO NOTHING`. In a **second statement**, acquire `SELECT revision … FOR UPDATE`. The first statement arbitrates simultaneous first publishers. The second locks an existing row and returns the committed revision after waiting.
4. A lower revision records `stale`. An identical published version records `noop`. For a higher revision, delete the day’s old details and aggregates, insert its new lines, rebuild product totals and advance the published revision. The success audit and staging cleanup commit in that same transaction. This rewrites one day on a correction and removes any omitted lines.
5. A publish exception rolls back both tables and the revision. Record failure in a separate transaction. Successful, stale and no-op attempts discard their staging; failed evidence is eligible for deletion after seven days. Run `docker compose exec airflow python -m retail prune` to perform cleanup. The run history remains available. An abrupt process kill can leave an audit row marked `running`; a fresh retry has an independent attempt ID.

## Reporting model

| Table | Grain and use |
|---|---|
| `fact_sales` | One source invoice line, keyed by date and ordinal within the published snapshot. Identical-looking rows retain their multiplicity. Invoice number alone cannot identify a line. |
| `dim_product`, `dim_customer` | Stable source identifiers. A blank customer maps to `Unknown`. Observed product description and customer country stay on the invoice line so late arrivals preserve historical values. |
| `dim_date` | One calendar day, with ISO weekday and starting date of its month. |
| `daily_product_sales` | One date/product combination, with line count, sales, signed cancellations, signed adjustments and net amount. |
| `published_days`, `file_versions`, `pipeline_runs` | Serve the current revision, enforce immutable accepted hashes and record individual attempts respectively. |

Amounts use PostgreSQL `numeric` and source precision. Each line contributes `quantity × unit_price`. A case-insensitive C-prefixed invoice contributes to cancellations. Other negative amounts contribute to adjustments, including credits with negative prices. Other lines contribute to sales. The aggregate enforces `sales + cancellations + adjustments = net`.

For a report that separates returns from other credits, aggregate the published product totals:

```sql
SELECT business_date,
       sum(sales) AS sales_gbp,
       sum(cancellations) AS cancellation_gbp,
       sum(adjustments) AS adjustment_gbp,
       sum(net) AS net_gbp
FROM uci.daily_product_sales
GROUP BY business_date
ORDER BY business_date;
```

## Test the publication guarantees

```sh
make test
make mutations
```

The suite runs 16 pytest cases against PostgreSQL in isolated, disposable schemas. GitHub Actions runs it with a PostgreSQL 17 service on pushes and pull requests. The mutation command modifies temporary copies of the publisher and requires the designated test to fail.

| Change introduced in temporary copy | Counterexample observed |
|---|---|
| Remove the initial control-row insert | The simultaneous first-publish test fails. On the intact publisher the contender waits at the INSERT until the first transaction commits. |
| Remove `FOR UPDATE` | A second connection acquires the existing day row with `NOWAIT`. The intact publisher makes that probe fail immediately with a lock conflict. |
| Read the revision before taking the row lock | An older publisher acts on an obsolete decision after waiting. The intact publisher reads v2 inside the lock, records the old attempt as stale and keeps £10. |

The concurrency tests synchronize two connections with events and inspect PostgreSQL’s blocking PIDs. Other cases cover duplicate delivery, shorter corrections, explicit empties, header/count/checksum errors, same-version hash conflicts, invalid rows, retry isolation, staging retention, parallel dates, fractional adjustments and reader visibility. A database trigger also forces a real insert error immediately after deletion.

## Portability

A BigQuery implementation could partition facts by business date. Replacing details and summary together would require a multi-statement transaction, with table-level contention between concurrent mutating transactions even for different dates. A port would need to retry the entire transaction with exponential backoff and re-evaluate the accepted revision. A single-table design could use standalone atomic `MERGE`, where mutations of the same partition can conflict. [BigQuery transactions](https://docs.cloud.google.com/bigquery/docs/transactions) · [DML concurrency](https://docs.cloud.google.com/bigquery/docs/data-manipulation-language)
