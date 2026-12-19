-- =============================================================================
-- FinOps Medallion Data Warehouse Initialization
-- Schemas: silver (cleaned OHLCV), gold (indicators & aggregations), monitoring
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS monitoring;

-- -----------------------------------------------------------------------------
-- SILVER LAYER: Cleaned, typed, and deduplicated daily stock quotes
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS silver.stock_quotes (
    ticker          VARCHAR(20)     NOT NULL,
    market          VARCHAR(10)     NOT NULL,
    trade_date      DATE            NOT NULL,
    open_price      NUMERIC(18, 6)  NOT NULL,
    high_price      NUMERIC(18, 6)  NOT NULL,
    low_price       NUMERIC(18, 6)  NOT NULL,
    close_price     NUMERIC(18, 6)  NOT NULL,
    adj_close       NUMERIC(18, 6),
    volume          BIGINT          NOT NULL DEFAULT 0,
    source_file     TEXT            NOT NULL,
    loaded_at       TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    PRIMARY KEY (ticker, trade_date)
);

CREATE INDEX IF NOT EXISTS idx_silver_quotes_trade_date
    ON silver.stock_quotes (trade_date DESC);

CREATE INDEX IF NOT EXISTS idx_silver_quotes_market
    ON silver.stock_quotes (market, trade_date DESC);

-- -----------------------------------------------------------------------------
-- GOLD LAYER: Technical indicators per ticker and trade_date
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS gold.technical_indicators (
    ticker              VARCHAR(20)     NOT NULL,
    market              VARCHAR(10)     NOT NULL,
    trade_date          DATE            NOT NULL,
    close_price         NUMERIC(18, 6)  NOT NULL,
    daily_return_pct    NUMERIC(10, 4),
    sma_7               NUMERIC(18, 6),
    sma_21              NUMERIC(18, 6),
    ema_12              NUMERIC(18, 6),
    rsi_14              NUMERIC(10, 4),
    bb_middle           NUMERIC(18, 6),
    bb_upper            NUMERIC(18, 6),
    bb_lower            NUMERIC(18, 6),
    volatility_20d      NUMERIC(10, 4),
    trend_signal        VARCHAR(12)     NOT NULL DEFAULT 'NEUTRAL',
    computed_at         TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    PRIMARY KEY (ticker, trade_date)
);

CREATE INDEX IF NOT EXISTS idx_gold_indicators_date
    ON gold.technical_indicators (trade_date DESC);

-- -----------------------------------------------------------------------------
-- GOLD LAYER: Aggregated daily market summary (B3, US, INDEX)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS gold.market_daily_summary (
    market              VARCHAR(10)     NOT NULL,
    trade_date          DATE            NOT NULL,
    assets_count        INTEGER         NOT NULL,
    avg_return_pct      NUMERIC(10, 4),
    top_gainer_ticker   VARCHAR(20),
    top_gainer_pct      NUMERIC(10, 4),
    top_loser_ticker    VARCHAR(20),
    top_loser_pct       NUMERIC(10, 4),
    total_volume        BIGINT          NOT NULL DEFAULT 0,
    computed_at         TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    PRIMARY KEY (market, trade_date)
);

-- -----------------------------------------------------------------------------
-- MONITORING LAYER: Idempotent market alerts & Airflow execution audit log
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS monitoring.market_alerts (
    ticker          VARCHAR(20)     NOT NULL,
    trade_date      DATE            NOT NULL,
    alert_type      VARCHAR(40)     NOT NULL,
    severity        VARCHAR(10)     NOT NULL,
    metric_value    NUMERIC(14, 4),
    threshold_value NUMERIC(14, 4),
    message         TEXT            NOT NULL,
    notified        BOOLEAN         NOT NULL DEFAULT FALSE,
    created_at      TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    PRIMARY KEY (ticker, trade_date, alert_type)
);

CREATE TABLE IF NOT EXISTS monitoring.pipeline_runs (
    id              BIGSERIAL       PRIMARY KEY,
    dag_id          VARCHAR(100)    NOT NULL,
    run_id          VARCHAR(150)    NOT NULL,
    task_id         VARCHAR(100)    NOT NULL,
    event_type      VARCHAR(20)     NOT NULL,
    try_number      INTEGER         NOT NULL DEFAULT 1,
    details         TEXT,
    logged_at       TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_pipeline_runs_dag_run
    ON monitoring.pipeline_runs (dag_id, run_id, logged_at DESC);
