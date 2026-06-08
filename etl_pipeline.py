"""
etl_pipeline.py
================
A small but production-style ETL pipeline that:

  1. EXTRACTS historical stock data from three different file formats
     (CSV, JSON, XML).
  2. CLEANSES dirty rows (null fields, negative prices/volume, bad dates,
     duplicates, whitespace in tickers, etc.).
  3. TRANSFORMS the dataset by computing per-ticker 7-day and 30-day
     simple moving averages of the closing price using vectorized
     pandas operations (no row-by-row Python loops).
  4. LOADS the cleansed and enriched data into a SQLite database
     (table: daily_metrics) defined by schema.sql.

All anomalies encountered during cleansing are written to
``etl_errors.log`` with a proper logging format.

Usage
-----
    python etl_pipeline.py \\
        --csv  data/stocks.csv \\
        --json data/stocks.json \\
        --xml  data/stocks.xml  \\
        --db   stocks.db        \\
        --schema schema.sql

Running with no arguments uses sensible defaults pointing at ``data/``.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sqlite3
import sys
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

import numpy as np
import pandas as pd

# ---------------------------------------------------------------------------
# Logging configuration
# ---------------------------------------------------------------------------
LOG_FILE = "etl_errors.log"

logger = logging.getLogger("stock_etl")
logger.setLevel(logging.DEBUG)
# Avoid adding duplicate handlers when the module is reloaded (e.g. in tests)
if not logger.handlers:
    _formatter = logging.Formatter(
        fmt="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    _file_handler = logging.FileHandler(LOG_FILE, mode="a", encoding="utf-8")
    _file_handler.setLevel(logging.WARNING)
    _file_handler.setFormatter(_formatter)
    logger.addHandler(_file_handler)

    _stream_handler = logging.StreamHandler(sys.stdout)
    _stream_handler.setLevel(logging.INFO)
    _stream_handler.setFormatter(_formatter)
    logger.addHandler(_stream_handler)


# ---------------------------------------------------------------------------
# Canonical schema
# ---------------------------------------------------------------------------
CANONICAL_COLUMNS = [
    "ticker",
    "trade_date",
    "open_price",
    "high_price",
    "low_price",
    "close_price",
    "volume",
]

# Map of raw field aliases -> canonical column name.
# Different file formats use different conventions; we normalize them here.
COLUMN_ALIASES = {
    # ticker
    "ticker": "ticker",
    "symbol": "ticker",
    "stock": "ticker",
    # date
    "date": "trade_date",
    "trade_date": "trade_date",
    "timestamp": "trade_date",
    # open
    "open": "open_price",
    "open_price": "open_price",
    "opening": "open_price",
    # high
    "high": "high_price",
    "high_price": "high_price",
    # low
    "low": "low_price",
    "low_price": "low_price",
    # close
    "close": "close_price",
    "close_price": "close_price",
    "closing": "close_price",
    "adj_close": "close_price",
    # volume
    "volume": "volume",
    "vol": "volume",
}

NUMERIC_PRICE_COLS = ["open_price", "high_price", "low_price", "close_price"]


# ---------------------------------------------------------------------------
# Data class for stats
# ---------------------------------------------------------------------------
@dataclass
class CleanseStats:
    rows_in: int = 0
    rows_out: int = 0
    dropped_null: int = 0
    dropped_negative: int = 0
    dropped_bad_date: int = 0
    dropped_duplicates: int = 0

    def as_dict(self) -> dict:
        return self.__dict__.copy()


# ===========================================================================
# EXTRACT
# ===========================================================================
def extract_csv(path: str | Path) -> pd.DataFrame:
    """Read a CSV file into a DataFrame. Returns an empty DF on failure."""
    path = Path(path)
    if not path.exists():
        logger.error("CSV file not found: %s", path)
        return pd.DataFrame()
    try:
        df = pd.read_csv(path)
        df["source_format"] = "csv"
        logger.info("Extracted %d rows from CSV %s", len(df), path)
        return df
    except Exception as exc:  # pragma: no cover - defensive
        logger.error("Failed to read CSV %s: %s", path, exc)
        return pd.DataFrame()


def extract_json(path: str | Path) -> pd.DataFrame:
    """Read a JSON file (list of records OR {"records": [...]} ) into a DF."""
    path = Path(path)
    if not path.exists():
        logger.error("JSON file not found: %s", path)
        return pd.DataFrame()
    try:
        with open(path, "r", encoding="utf-8") as fh:
            payload = json.load(fh)
        if isinstance(payload, dict):
            # Try common wrapper keys
            for key in ("records", "data", "stocks", "rows"):
                if key in payload and isinstance(payload[key], list):
                    payload = payload[key]
                    break
        if not isinstance(payload, list):
            logger.error("JSON payload at %s is not a list of records", path)
            return pd.DataFrame()
        df = pd.DataFrame(payload)
        df["source_format"] = "json"
        logger.info("Extracted %d rows from JSON %s", len(df), path)
        return df
    except Exception as exc:
        logger.error("Failed to read JSON %s: %s", path, exc)
        return pd.DataFrame()


def extract_xml(path: str | Path) -> pd.DataFrame:
    """Read an XML file of the form <stocks><record>...</record>...</stocks>."""
    path = Path(path)
    if not path.exists():
        logger.error("XML file not found: %s", path)
        return pd.DataFrame()
    try:
        tree = ET.parse(path)
        root = tree.getroot()
        records = []
        # We accept either <record> or any direct child as a row container.
        children = list(root)
        for node in children:
            row = {child.tag.lower(): (child.text or "").strip() for child in node}
            if row:
                records.append(row)
        df = pd.DataFrame(records)
        df["source_format"] = "xml"
        logger.info("Extracted %d rows from XML %s", len(df), path)
        return df
    except Exception as exc:
        logger.error("Failed to read XML %s: %s", path, exc)
        return pd.DataFrame()


# ===========================================================================
# CLEANSE / STANDARDIZE
# ===========================================================================
def standardize_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Lower-case column names and apply the alias map."""
    if df.empty:
        return df
    df = df.copy()
    df.columns = [str(c).strip().lower() for c in df.columns]
    rename_map = {c: COLUMN_ALIASES[c] for c in df.columns if c in COLUMN_ALIASES}
    df = df.rename(columns=rename_map)
    # Drop columns not in canonical set (except source_format which we keep)
    keep = set(CANONICAL_COLUMNS) | {"source_format"}
    drop_cols = [c for c in df.columns if c not in keep]
    if drop_cols:
        logger.debug("Dropping unknown columns: %s", drop_cols)
        df = df.drop(columns=drop_cols)
    return df


def cleanse(df: pd.DataFrame) -> tuple[pd.DataFrame, CleanseStats]:
    """
    Apply data-quality rules:

      * Drop rows with nulls in required fields.
      * Drop rows with negative prices or volume.
      * Drop rows whose date cannot be parsed.
      * Drop duplicates on (ticker, trade_date).
      * Strip / upper-case ticker.
    """
    stats = CleanseStats(rows_in=len(df))

    if df.empty:
        return df, stats

    df = df.copy()

    # --- Strip / standardize ticker ---
    if "ticker" in df.columns:
        df["ticker"] = (
            df["ticker"].astype(str).str.strip().str.upper().replace({"": np.nan, "NAN": np.nan})
        )

    # --- Coerce numeric columns ---
    for col in NUMERIC_PRICE_COLS + ["volume"]:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    # --- Parse trade_date ---
    if "trade_date" in df.columns:
        parsed = pd.to_datetime(df["trade_date"], errors="coerce", utc=False)
        bad_date_mask = parsed.isna() & df["trade_date"].notna()
        n_bad_dates = int(bad_date_mask.sum())
        if n_bad_dates:
            for bad_val in df.loc[bad_date_mask, "trade_date"].unique()[:10]:
                logger.warning("Unparseable date dropped: %r", bad_val)
        df["trade_date"] = parsed

    # --- Null check on required columns ---
    required = [c for c in CANONICAL_COLUMNS if c in df.columns]
    null_mask = df[required].isna().any(axis=1)
    n_nulls = int(null_mask.sum())
    if n_nulls:
        logger.warning("Dropping %d rows with null values in required fields", n_nulls)
    stats.dropped_null = n_nulls
    stats.dropped_bad_date = int(((df["trade_date"].isna()) & null_mask).sum()) if "trade_date" in df.columns else 0
    df = df[~null_mask]

    # --- Negative prices / volume ---
    neg_mask = pd.Series(False, index=df.index)
    for col in NUMERIC_PRICE_COLS + ["volume"]:
        if col in df.columns:
            neg_mask = neg_mask | (df[col] < 0)
    n_neg = int(neg_mask.sum())
    if n_neg:
        logger.warning("Dropping %d rows with negative prices or volume", n_neg)
    stats.dropped_negative = n_neg
    df = df[~neg_mask]

    # --- High/Low sanity: low must be <= high ---
    if {"high_price", "low_price"}.issubset(df.columns):
        inverted = df["low_price"] > df["high_price"]
        n_inv = int(inverted.sum())
        if n_inv:
            logger.warning("Dropping %d rows where low_price > high_price", n_inv)
            df = df[~inverted]

    # --- Duplicates ---
    if {"ticker", "trade_date"}.issubset(df.columns):
        before = len(df)
        df = df.drop_duplicates(subset=["ticker", "trade_date"], keep="last")
        n_dup = before - len(df)
        if n_dup:
            logger.warning("Dropped %d duplicate (ticker, trade_date) rows", n_dup)
        stats.dropped_duplicates = n_dup

    # --- Cast volume to int (after dropping bad rows) ---
    if "volume" in df.columns:
        df["volume"] = df["volume"].astype(np.int64)

    # Normalize trade_date to date (no time component)
    if "trade_date" in df.columns:
        df["trade_date"] = df["trade_date"].dt.date

    stats.rows_out = len(df)
    logger.info(
        "Cleanse complete: in=%d out=%d (nulls=%d, neg=%d, dups=%d)",
        stats.rows_in,
        stats.rows_out,
        stats.dropped_null,
        stats.dropped_negative,
        stats.dropped_duplicates,
    )
    return df.reset_index(drop=True), stats


# ===========================================================================
# TRANSFORM
# ===========================================================================
def compute_moving_averages(df: pd.DataFrame) -> pd.DataFrame:
    """
    Add ``ma_7`` and ``ma_30`` columns containing the simple moving average
    of close_price per ticker, computed with vectorized pandas operations.

    Implementation notes:
      * Sort by (ticker, trade_date).
      * Use groupby().rolling() which is fully vectorized in C.
      * min_periods=1 so the first rows still get a value (partial window).
    """
    if df.empty:
        df["ma_7"] = pd.Series(dtype="float64")
        df["ma_30"] = pd.Series(dtype="float64")
        return df

    df = df.sort_values(["ticker", "trade_date"]).reset_index(drop=True)

    grouped_close = df.groupby("ticker")["close_price"]
    df["ma_7"] = (
        grouped_close.rolling(window=7, min_periods=1).mean().reset_index(level=0, drop=True)
    )
    df["ma_30"] = (
        grouped_close.rolling(window=30, min_periods=1).mean().reset_index(level=0, drop=True)
    )

    # Round for cleaner storage / display
    df["ma_7"] = df["ma_7"].round(4)
    df["ma_30"] = df["ma_30"].round(4)
    return df


# ===========================================================================
# LOAD
# ===========================================================================
def init_db(db_path: str | Path, schema_path: str | Path) -> sqlite3.Connection:
    """Create / reset the SQLite database using schema.sql."""
    db_path = str(db_path)
    schema_path = Path(schema_path)
    if not schema_path.exists():
        raise FileNotFoundError(f"schema file not found: {schema_path}")
    conn = sqlite3.connect(db_path)
    with open(schema_path, "r", encoding="utf-8") as fh:
        conn.executescript(fh.read())
    conn.commit()
    logger.info("Initialized SQLite database at %s", db_path)
    return conn


def load_to_sqlite(df: pd.DataFrame, conn: sqlite3.Connection) -> int:
    """Insert rows into daily_metrics. Returns the number of rows written."""
    if df.empty:
        logger.warning("No rows to load into daily_metrics.")
        return 0

    cols = [
        "ticker",
        "trade_date",
        "open_price",
        "high_price",
        "low_price",
        "close_price",
        "volume",
        "ma_7",
        "ma_30",
        "source_format",
    ]
    payload = df[cols].copy()
    # SQLite likes ISO date strings
    payload["trade_date"] = payload["trade_date"].astype(str)

    payload.to_sql("daily_metrics", conn, if_exists="append", index=False)
    conn.commit()
    n = len(payload)
    logger.info("Loaded %d rows into daily_metrics", n)
    return n


# ===========================================================================
# PIPELINE ORCHESTRATION
# ===========================================================================
def run_pipeline(
    csv_path: Optional[str] = None,
    json_path: Optional[str] = None,
    xml_path: Optional[str] = None,
    db_path: str = "stocks.db",
    schema_path: str = "schema.sql",
) -> dict:
    """Run the full ETL pipeline and return a small summary dict."""
    frames = []
    if csv_path:
        frames.append(standardize_columns(extract_csv(csv_path)))
    if json_path:
        frames.append(standardize_columns(extract_json(json_path)))
    if xml_path:
        frames.append(standardize_columns(extract_xml(xml_path)))

    frames = [f for f in frames if not f.empty]
    if not frames:
        logger.error("No input data extracted from any source. Aborting.")
        return {"rows_loaded": 0}

    raw = pd.concat(frames, ignore_index=True, sort=False)
    cleansed, stats = cleanse(raw)
    enriched = compute_moving_averages(cleansed)

    conn = init_db(db_path, schema_path)
    try:
        n_loaded = load_to_sqlite(enriched, conn)
    finally:
        conn.close()

    summary = {"rows_loaded": n_loaded, **stats.as_dict()}
    logger.info("Pipeline summary: %s", summary)
    return summary


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def _build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Stock ETL pipeline")
    p.add_argument("--csv", default="data/stocks.csv", help="Path to CSV input")
    p.add_argument("--json", default="data/stocks.json", help="Path to JSON input")
    p.add_argument("--xml", default="data/stocks.xml", help="Path to XML input")
    p.add_argument("--db", default="stocks.db", help="Path to output SQLite database")
    p.add_argument("--schema", default="schema.sql", help="Path to schema.sql")
    return p


def main(argv: Optional[list[str]] = None) -> int:
    args = _build_arg_parser().parse_args(argv)
    summary = run_pipeline(
        csv_path=args.csv if os.path.exists(args.csv) else None,
        json_path=args.json if os.path.exists(args.json) else None,
        xml_path=args.xml if os.path.exists(args.xml) else None,
        db_path=args.db,
        schema_path=args.schema,
    )
    print("\n=== ETL summary ===")
    for k, v in summary.items():
        print(f"{k:>20s}: {v}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
