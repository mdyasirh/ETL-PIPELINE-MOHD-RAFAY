-- =====================================================================
-- Schema definition for the stock ETL pipeline.
-- Target database: SQLite 3
-- Table: daily_metrics
--   Stores cleansed daily OHLCV data plus computed moving averages.
-- =====================================================================

DROP TABLE IF EXISTS daily_metrics;

CREATE TABLE daily_metrics (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    ticker          TEXT      NOT NULL,
    trade_date      DATE      NOT NULL,
    open_price      REAL      NOT NULL CHECK (open_price  >= 0),
    high_price      REAL      NOT NULL CHECK (high_price  >= 0),
    low_price       REAL      NOT NULL CHECK (low_price   >= 0),
    close_price     REAL      NOT NULL CHECK (close_price >= 0),
    volume          INTEGER   NOT NULL CHECK (volume      >= 0),
    ma_7            REAL,
    ma_30           REAL,
    source_format   TEXT      NOT NULL,
    ingested_at     TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (ticker, trade_date)
);

-- Helpful indexes for typical analytical queries
CREATE INDEX IF NOT EXISTS idx_daily_metrics_ticker      ON daily_metrics(ticker);
CREATE INDEX IF NOT EXISTS idx_daily_metrics_trade_date  ON daily_metrics(trade_date);
CREATE INDEX IF NOT EXISTS idx_daily_metrics_ticker_date ON daily_metrics(ticker, trade_date);
