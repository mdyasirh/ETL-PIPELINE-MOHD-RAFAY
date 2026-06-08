"""
Tests for etl_pipeline.py

Run from the project root with:

    pytest -v
"""
from __future__ import annotations

import json
import sqlite3
import sys
import textwrap
from pathlib import Path

import pandas as pd
import pytest

# Make project root importable
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import etl_pipeline as etl  # noqa: E402


# ---------------------------------------------------------------------------
# Fixtures: tiny in-memory test files
# ---------------------------------------------------------------------------
@pytest.fixture
def tmp_csv(tmp_path: Path) -> Path:
    p = tmp_path / "stocks.csv"
    p.write_text(
        textwrap.dedent(
            """\
            symbol,date,open,high,low,close,volume
            AAA,2024-01-02,10,11,9,10.5,1000
            AAA,2024-01-03,10.5,11.5,10,11,1100
            AAA,2024-01-04,11,12,10.5,11.5,1200
            AAA,bad-date,1,2,3,4,5
            AAA,2024-01-05,-1,2,1,1.5,1000
            AAA,2024-01-06,1,2,1,1.5,-1000
            AAA,2024-01-07,,2,1,1.5,1000
            AAA,2024-01-02,10,11,9,10.5,1000
            """
        ),
        encoding="utf-8",
    )
    return p


@pytest.fixture
def tmp_json(tmp_path: Path) -> Path:
    p = tmp_path / "stocks.json"
    p.write_text(
        json.dumps(
            {
                "records": [
                    {"ticker": "BBB", "date": "2024-01-02", "open": 50, "high": 51, "low": 49, "close": 50.5, "volume": 5000},
                    {"ticker": "BBB", "date": "2024-01-03", "open": 50.5, "high": 52, "low": 50, "close": 51.5, "volume": 5500},
                    {"ticker": "BBB", "date": "2024-01-04", "open": 51, "high": 53, "low": 50.5, "close": 52, "volume": 6000},
                    {"ticker": "  bbb  ", "date": "2024-01-05", "open": 52, "high": 53, "low": 51, "close": 52.5, "volume": 5800},
                ]
            }
        ),
        encoding="utf-8",
    )
    return p


@pytest.fixture
def tmp_xml(tmp_path: Path) -> Path:
    p = tmp_path / "stocks.xml"
    p.write_text(
        textwrap.dedent(
            """\
            <?xml version="1.0" encoding="UTF-8"?>
            <stocks>
              <record><ticker>CCC</ticker><date>2024-01-02</date><open>100</open><high>101</high><low>99</low><close>100.5</close><volume>9000</volume></record>
              <record><ticker>CCC</ticker><date>2024-01-03</date><open>100.5</open><high>102</high><low>100</low><close>101</close><volume>9500</volume></record>
              <record><ticker>CCC</ticker><date>2024-01-04</date><open>101</open><high>103</high><low>100.5</low><close>102</close><volume>9700</volume></record>
            </stocks>
            """
        ),
        encoding="utf-8",
    )
    return p


# ---------------------------------------------------------------------------
# Extraction tests
# ---------------------------------------------------------------------------
def test_extract_csv(tmp_csv):
    df = etl.extract_csv(tmp_csv)
    assert not df.empty
    assert "source_format" in df.columns
    assert df["source_format"].iloc[0] == "csv"


def test_extract_json(tmp_json):
    df = etl.extract_json(tmp_json)
    assert not df.empty
    assert len(df) == 4
    assert df["source_format"].iloc[0] == "json"


def test_extract_xml(tmp_xml):
    df = etl.extract_xml(tmp_xml)
    assert not df.empty
    assert len(df) == 3
    assert df["source_format"].iloc[0] == "xml"


def test_extract_missing_file(tmp_path):
    df = etl.extract_csv(tmp_path / "does_not_exist.csv")
    assert df.empty


# ---------------------------------------------------------------------------
# Standardize columns
# ---------------------------------------------------------------------------
def test_standardize_renames_aliases():
    raw = pd.DataFrame(
        {"Symbol": ["AAA"], "Date": ["2024-01-02"], "Open": [1], "High": [2],
         "Low": [0.5], "Close": [1.5], "Volume": [100], "source_format": ["csv"]}
    )
    out = etl.standardize_columns(raw)
    assert set(out.columns) >= set(etl.CANONICAL_COLUMNS)
    assert "ticker" in out.columns
    assert "trade_date" in out.columns
    assert "close_price" in out.columns


def test_standardize_drops_unknown_columns():
    raw = pd.DataFrame(
        {"symbol": ["AAA"], "date": ["2024-01-02"], "open": [1], "high": [2],
         "low": [0.5], "close": [1.5], "volume": [100], "garbage": ["x"], "source_format": ["csv"]}
    )
    out = etl.standardize_columns(raw)
    assert "garbage" not in out.columns


# ---------------------------------------------------------------------------
# Cleanse tests
# ---------------------------------------------------------------------------
def test_cleanse_drops_nulls_negatives_bad_dates_and_dedup(tmp_csv):
    df = etl.standardize_columns(etl.extract_csv(tmp_csv))
    cleaned, stats = etl.cleanse(df)

    # Expected to keep only the 3 good unique rows
    assert stats.rows_in == 8
    assert stats.rows_out == 3
    assert stats.dropped_null >= 2          # bad-date + null open + (negative + neg-vol rows also flagged)
    assert stats.dropped_duplicates >= 1
    assert (cleaned["close_price"] > 0).all()
    assert (cleaned["volume"] >= 0).all()


def test_cleanse_strips_and_uppercases_ticker(tmp_json):
    df = etl.standardize_columns(etl.extract_json(tmp_json))
    cleaned, _ = etl.cleanse(df)
    assert (cleaned["ticker"] == "BBB").all()


def test_cleanse_drops_inverted_high_low():
    df = pd.DataFrame(
        {
            "ticker": ["X", "X"],
            "trade_date": ["2024-01-02", "2024-01-03"],
            "open_price": [10, 10],
            "high_price": [9, 11],   # row 0 inverted: high < low
            "low_price": [11, 9],
            "close_price": [10, 10],
            "volume": [100, 100],
            "source_format": ["csv", "csv"],
        }
    )
    cleaned, _ = etl.cleanse(df)
    assert len(cleaned) == 1
    assert str(cleaned["trade_date"].iloc[0]) == "2024-01-03"


# ---------------------------------------------------------------------------
# Transformation tests
# ---------------------------------------------------------------------------
def test_moving_averages_vectorized():
    # 10 sequential days, two tickers
    dates = pd.date_range("2024-01-02", periods=10, freq="D").date
    data = []
    for t, base in [("AAA", 10), ("BBB", 100)]:
        for i, d in enumerate(dates):
            data.append(
                {
                    "ticker": t,
                    "trade_date": d,
                    "open_price": base + i,
                    "high_price": base + i + 1,
                    "low_price": base + i - 1,
                    "close_price": base + i,
                    "volume": 1000,
                    "source_format": "csv",
                }
            )
    df = pd.DataFrame(data)
    out = etl.compute_moving_averages(df)
    assert "ma_7" in out.columns and "ma_30" in out.columns

    # On day 7 (index 6) the 7-day MA for AAA should be mean(10..16) = 13
    aaa = out[out["ticker"] == "AAA"].reset_index(drop=True)
    assert aaa.loc[6, "ma_7"] == pytest.approx(13.0)
    # ma_30 with min_periods=1 equals expanding mean here (only 10 rows)
    assert aaa.loc[9, "ma_30"] == pytest.approx(sum(range(10, 20)) / 10)


def test_moving_averages_per_ticker_isolation():
    df = pd.DataFrame(
        {
            "ticker": ["A", "A", "B", "B"],
            "trade_date": pd.to_datetime(["2024-01-02", "2024-01-03", "2024-01-02", "2024-01-03"]).date,
            "open_price": [1, 2, 100, 200],
            "high_price": [1, 2, 100, 200],
            "low_price": [1, 2, 100, 200],
            "close_price": [10, 20, 100, 200],
            "volume": [1, 1, 1, 1],
            "source_format": ["csv"] * 4,
        }
    )
    out = etl.compute_moving_averages(df)
    a = out[out["ticker"] == "A"]["ma_7"].tolist()
    b = out[out["ticker"] == "B"]["ma_7"].tolist()
    assert a == [10.0, 15.0]    # A's MA never mixes with B
    assert b == [100.0, 150.0]


# ---------------------------------------------------------------------------
# Load + end-to-end tests
# ---------------------------------------------------------------------------
def test_init_db_and_load(tmp_path):
    db_path = tmp_path / "test.db"
    schema_path = ROOT / "schema.sql"
    conn = etl.init_db(db_path, schema_path)
    df = pd.DataFrame(
        {
            "ticker": ["AAA"],
            "trade_date": ["2024-01-02"],
            "open_price": [10.0],
            "high_price": [11.0],
            "low_price": [9.0],
            "close_price": [10.5],
            "volume": [1000],
            "ma_7": [10.5],
            "ma_30": [10.5],
            "source_format": ["csv"],
        }
    )
    n = etl.load_to_sqlite(df, conn)
    assert n == 1
    row = conn.execute("SELECT ticker, close_price, ma_7 FROM daily_metrics").fetchone()
    conn.close()
    assert row == ("AAA", 10.5, 10.5)


def test_run_pipeline_end_to_end(tmp_csv, tmp_json, tmp_xml, tmp_path):
    db_path = tmp_path / "out.db"
    schema_path = ROOT / "schema.sql"
    summary = etl.run_pipeline(
        csv_path=str(tmp_csv),
        json_path=str(tmp_json),
        xml_path=str(tmp_xml),
        db_path=str(db_path),
        schema_path=str(schema_path),
    )
    assert summary["rows_loaded"] > 0

    conn = sqlite3.connect(db_path)
    tickers = {row[0] for row in conn.execute("SELECT DISTINCT ticker FROM daily_metrics")}
    assert tickers == {"AAA", "BBB", "CCC"}

    # Schema sanity
    cols = [r[1] for r in conn.execute("PRAGMA table_info(daily_metrics)").fetchall()]
    for required in ("ticker", "trade_date", "open_price", "high_price",
                     "low_price", "close_price", "volume", "ma_7", "ma_30"):
        assert required in cols

    # MA columns populated
    nulls = conn.execute("SELECT COUNT(*) FROM daily_metrics WHERE ma_7 IS NULL").fetchone()[0]
    assert nulls == 0
    conn.close()
