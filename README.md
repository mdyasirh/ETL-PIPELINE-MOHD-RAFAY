# Stock ETL Pipeline

A small but production-style **Python ETL pipeline** that ingests historical
stock data from three file formats (**CSV**, **JSON**, **XML**), cleanses the
data, computes per-ticker **7-day** and **30-day** moving averages, and loads
the result into a **SQLite** database table called `daily_metrics`.

The project is intentionally compact (one core module + schema + tests) so it
is easy to read end-to-end, but it follows real-world ETL patterns:
schema-driven loading, structured logging of every data-quality decision,
vectorized pandas transformations, idempotent re-runs, and a unit-test suite.

---

## Project structure

```
etl_project/
├── etl_pipeline.py         # Core ETL logic (extract / cleanse / transform / load)
├── schema.sql              # SQLite schema for daily_metrics
├── requirements.txt        # Python dependencies
├── README.md               # This file
├── etl_errors.log          # Created at first run; per-row data-quality warnings
├── data/
│   ├── stocks.csv          # Test data – AAPL, includes some dirty rows
│   ├── stocks.json         # Test data – MSFT, includes some dirty rows
│   └── stocks.xml          # Test data – GOOG,  includes some dirty rows
└── tests/
    └── test_etl_pipeline.py  # Pytest suite covering extract/cleanse/transform/load
```

---

## What the pipeline does

1. **Extract** – Reads CSV, JSON and XML files. Each format may use different
   column names (e.g. `symbol` vs `ticker`, `date` vs `timestamp`,
   `close` vs `adj_close`); the loader normalizes them through an alias map.

2. **Cleanse / standardize**
   - Rename columns to a canonical schema (`ticker`, `trade_date`,
     `open_price`, `high_price`, `low_price`, `close_price`, `volume`).
   - Coerce numeric columns and parse dates.
   - Drop rows with **null** values in required fields.
   - Drop rows with **negative** prices or volume.
   - Drop rows with **unparseable dates**.
   - Drop rows where `low_price > high_price` (inverted bands).
   - Strip whitespace and upper-case the ticker symbol.
   - De-duplicate on `(ticker, trade_date)`, keeping the last occurrence.
   - Every drop is logged to `etl_errors.log`.

3. **Transform** – Computes a **7-day** and **30-day simple moving average**
   of `close_price` *per ticker* using a fully vectorized
   `groupby(...).rolling(...).mean()` operation. `min_periods=1` so the early
   rows still receive a (partial-window) value.

4. **Load** – Initializes `stocks.db` from `schema.sql` and bulk-inserts the
   enriched DataFrame into the `daily_metrics` table.

---

## Setup

Requires Python 3.10+.

```bash
# 1. (optional) create a virtual environment
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate

# 2. install dependencies
pip install -r requirements.txt
```

---

## Run the pipeline

From the project root:

```bash
python etl_pipeline.py
```

That uses the defaults:

| Flag       | Default              |
|------------|----------------------|
| `--csv`    | `data/stocks.csv`    |
| `--json`   | `data/stocks.json`   |
| `--xml`    | `data/stocks.xml`    |
| `--db`     | `stocks.db`          |
| `--schema` | `schema.sql`         |

You can override any of them, e.g.:

```bash
python etl_pipeline.py --csv data/stocks.csv --db /tmp/out.db
```

After the run you will see a summary like:

```
=== ETL summary ===
         rows_loaded: 96
             rows_in: 107
            rows_out: 96
        dropped_null: 6
    dropped_negative: 3
      dropped_bad_date: 2
   dropped_duplicates: 1
```

Inspect the database:

```bash
sqlite3 stocks.db "SELECT ticker, trade_date, close_price, ma_7, ma_30
                   FROM daily_metrics
                   ORDER BY ticker, trade_date
                   LIMIT 10;"
```

Inspect data-quality issues that were filtered out:

```bash
tail -n 40 etl_errors.log
```

---

## Run the tests

The test suite uses **pytest** and covers extraction (all three formats),
column standardization, every cleansing rule, the vectorized moving-average
computation (including per-ticker isolation), the SQL load step, and an
end-to-end run.

From the project root:

```bash
pytest -v
```

Or run a single test:

```bash
pytest tests/test_etl_pipeline.py::test_moving_averages_vectorized -v
```

All tests use isolated temp directories, so they do **not** touch your real
`stocks.db` or `data/` files.

---

## Notes on the test data

The provided `data/` files intentionally contain *dirty* rows so you can see
the cleansing logic in action:

- `stocks.csv` – contains an unparseable date, a negative price, a negative
  volume, a null open price, and a duplicate row.
- `stocks.json` – contains a null open, a negative close, an inverted
  high/low, and a ticker with stray whitespace and mixed case.
- `stocks.xml` – contains an unparseable date, an empty `<open>` field,
  and a negative `<high>`.

After ETL these bad rows should be **absent** from `daily_metrics` but
**present** as warnings in `etl_errors.log`.
# ETL-PIPELINE-MOHD-RAFAY
