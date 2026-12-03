CREATE TABLE IF NOT EXISTS pipeline_runs (
    attempt_id uuid PRIMARY KEY, dag_run_id text, business_date date NOT NULL,
    revision integer, sha256 text, input_rows integer, output_rows integer,
    status text NOT NULL CHECK (status IN ('running','published','noop','stale','failed')),
    error text, started_at timestamptz NOT NULL DEFAULT now(), finished_at timestamptz
);
CREATE INDEX IF NOT EXISTS runs_by_day ON pipeline_runs (business_date, started_at);
CREATE TABLE IF NOT EXISTS file_versions (
    business_date date NOT NULL, revision integer NOT NULL CHECK (revision > 0),
    sha256 text NOT NULL, PRIMARY KEY (business_date, revision)
);
CREATE TABLE IF NOT EXISTS published_days (
    business_date date PRIMARY KEY, revision integer,
    FOREIGN KEY (business_date, revision) REFERENCES file_versions
);
CREATE TABLE IF NOT EXISTS staging_sales (
    attempt_id uuid NOT NULL REFERENCES pipeline_runs, line_no integer NOT NULL,
    invoice_no text NOT NULL, stock_code text NOT NULL, description text,
    quantity integer NOT NULL, invoice_time timestamp NOT NULL, unit_price numeric NOT NULL,
    customer_id text NOT NULL, country text NOT NULL, PRIMARY KEY (attempt_id, line_no)
);
CREATE TABLE IF NOT EXISTS rejected_rows (
    attempt_id uuid NOT NULL REFERENCES pipeline_runs, line_no integer NOT NULL,
    raw_row jsonb NOT NULL, reason text NOT NULL, PRIMARY KEY (attempt_id, line_no)
);
CREATE TABLE IF NOT EXISTS dim_product (stock_code text PRIMARY KEY);
CREATE TABLE IF NOT EXISTS dim_customer (customer_id text PRIMARY KEY);
CREATE TABLE IF NOT EXISTS dim_date (
    business_date date PRIMARY KEY, iso_weekday integer NOT NULL, month_start date NOT NULL
);
CREATE TABLE IF NOT EXISTS fact_sales (
    business_date date NOT NULL REFERENCES dim_date, line_no integer NOT NULL,
    invoice_no text NOT NULL, stock_code text NOT NULL REFERENCES dim_product,
    description text, quantity integer NOT NULL, invoice_time timestamp NOT NULL,
    unit_price numeric NOT NULL, customer_id text NOT NULL REFERENCES dim_customer,
    country text NOT NULL, amount numeric GENERATED ALWAYS AS (quantity * unit_price) STORED,
    PRIMARY KEY (business_date, line_no)
);
CREATE TABLE IF NOT EXISTS daily_product_sales (
    business_date date NOT NULL REFERENCES dim_date, stock_code text NOT NULL REFERENCES dim_product,
    line_count integer NOT NULL, sales numeric NOT NULL, cancellations numeric NOT NULL,
    adjustments numeric NOT NULL, net numeric NOT NULL, PRIMARY KEY (business_date, stock_code),
    CHECK (net = sales + cancellations + adjustments)
);
