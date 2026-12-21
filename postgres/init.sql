-- Initialize schema for Real-Time Stock Streaming Pipeline
-- Stores multi-timeframe (1s, 5s, 1m) tumbling window aggregations written by Apache Flink

CREATE TABLE IF NOT EXISTS stock_windows (
    window_start TIMESTAMP NOT NULL,
    window_size  VARCHAR(5) NOT NULL,
    symbol       VARCHAR(10) NOT NULL,
    tick_count   BIGINT NOT NULL,
    avg_price    DOUBLE PRECISION NOT NULL,
    min_price    DOUBLE PRECISION NOT NULL,
    max_price    DOUBLE PRECISION NOT NULL,
    total_volume BIGINT NOT NULL,
    PRIMARY KEY (window_start, window_size, symbol)
);

CREATE INDEX IF NOT EXISTS idx_stock_windows_size_start
    ON stock_windows (window_size, window_start DESC);

CREATE INDEX IF NOT EXISTS idx_stock_windows_symbol_size_start
    ON stock_windows (symbol, window_size, window_start DESC);
