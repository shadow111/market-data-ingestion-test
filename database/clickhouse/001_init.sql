-- ClickHouse Migration: Create tables for market data pipeline

-- Create database if not exists
CREATE DATABASE IF NOT EXISTS market_data;

USE market_data;

-- Create trades table
CREATE TABLE IF NOT EXISTS trades
(
    -- Core fields from Python normalizer
    event_id String,
    timestamp DateTime64(3, 'UTC'),
    venue String,
    symbol String,
    price Decimal64(8),
    volume Decimal128(18),
    side Nullable(String),
    trade_type String,
    confirmations UInt32 DEFAULT 0,
    confirmation_status String DEFAULT 'unknown',
    quality_score Nullable(Float32),
    raw_data String,
    timestamp_ms UInt64,
    value_usd String,
    venue_trade_id String,
    ingestion_timestamp DateTime64(3, 'UTC'),
    latency_ms UInt32,
    content_hash String,
    ingestion_time DateTime64(3, 'UTC') DEFAULT now64(3),

    date Date DEFAULT toDate(timestamp),
    hour DateTime DEFAULT toStartOfHour(timestamp)
)
ENGINE = ReplacingMergeTree()
PARTITION BY toYYYYMM(timestamp)
ORDER BY (venue, symbol, timestamp, event_id)
PRIMARY KEY (venue, symbol, timestamp)
SETTINGS index_granularity = 8192;

-- Create buffer table for high-throughput inserts
-- Python writes to trades_buffer (from env DB_TABLE_TRADES)
CREATE TABLE IF NOT EXISTS trades_buffer AS trades
ENGINE = Buffer(market_data, trades, 16, 10, 100, 10000, 1000000, 10000000, 100000000);

-- Create quality reports table
CREATE TABLE IF NOT EXISTS quality_reports
(
    report_id String,
    timestamp DateTime64(3, 'UTC'),
    venue String,
    window_minutes UInt32,
    total_records UInt32 DEFAULT 0,
    valid_records UInt32 DEFAULT 0,
    duplicate_records UInt32 DEFAULT 0,
    invalid_records UInt32 DEFAULT 0,
    quality_score Float32,
    report_data String,  -- Full JSON stored as String
    created_at DateTime64(3, 'UTC') DEFAULT now64(3),

    -- Computed columns
    date Date DEFAULT toDate(timestamp)
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(timestamp)
ORDER BY (venue, timestamp, report_id)
PRIMARY KEY (venue, timestamp)
SETTINGS index_granularity = 8192;

-- Create user and grant permissions
CREATE USER IF NOT EXISTS market_user IDENTIFIED WITH plaintext_password BY 'market_pass_123';
GRANT ALL ON market_data.* TO market_user;

