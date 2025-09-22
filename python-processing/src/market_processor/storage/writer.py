"""Storage manager for writing data to ClickHouse."""

import os
import json
from typing import List
from datetime import datetime

import clickhouse_connect
from clickhouse_connect.driver import Client
import structlog

logger = structlog.get_logger()


class StorageManager:
    """Manages storage of trades and quality reports to ClickHouse."""

    def __init__(self):
        """Initialize storage manager."""
        password = os.getenv("DB_PASSWORD")
        if not password:
            raise ValueError("DB_PASSWORD environment variable is required")

        self.db_config = {
            "host": os.getenv("DB_HOST", "localhost"),
            "port": int(os.getenv("DB_PORT", "8123")),
            "database": os.getenv("DB_NAME", "market_data"),
            "username": os.getenv("DB_USER", "market_user"),
            "password": password,
        }

        self.client: Client | None = None
        self.batch_size = int(os.getenv("DB_BATCH_SIZE", "100"))
        self.max_block_size = int(os.getenv("DB_MAX_BLOCK_SIZE", "100000"))
        self.table_trades = os.getenv("DB_TABLE_TRADES", "trades_buffer")
        self.table_quality = os.getenv("DB_TABLE_QUALITY", "quality_reports")

    async def initialize(self):
        """Initialize ClickHouse client connection."""
        try:
            self.client = clickhouse_connect.get_client(
                **self.db_config,
                settings={
                    'max_block_size': self.max_block_size,
                    'async_insert': 1,
                    'wait_for_async_insert': 1,
                }
            )

            self.client.command("CREATE DATABASE IF NOT EXISTS market_data")
            self.client.database = "market_data"

            safe_config = {k: v for k, v in self.db_config.items() if k != "password"}
            logger.info("ClickHouse client initialized", **safe_config)
        except Exception as e:
            logger.error(f"Failed to initialize ClickHouse client: {e}")
            raise

    async def close(self):
        """Close ClickHouse connection."""
        if self.client:
            self.client.close()
            logger.info("ClickHouse client closed")

    async def store_trades(self, trades: List[dict]):
        """Store normalized trades in ClickHouse."""
        if not trades or not self.client:
            return

        try:
            insert_data = []
            column_names = [
                "event_id", "timestamp", "venue", "symbol", "price",
                "volume", "side", "trade_type", "confirmations",
                "confirmation_status", "quality_score", "raw_data"
            ]

            for trade in trades:
                ts = datetime.fromisoformat(trade["timestamp"].replace("Z", "+00:00"))

                raw_data_json = json.dumps(trade.get("raw_data", {}))

                insert_data.append([
                    trade["event_id"],
                    ts,
                    trade["venue"],
                    trade["symbol"],
                    float(trade["price"]),
                    float(trade["volume"]),
                    trade.get("side"),
                    trade["trade_type"],
                    trade.get("confirmations", 0),
                    trade.get("confirmation_status", "unknown"),
                    float(trade.get("quality_score", 0.0)) if trade.get("quality_score") is not None else 0.0,
                    raw_data_json,
                ])

            self.client.insert(
                table=self.table_trades,
                data=insert_data,
                column_names=column_names,
                settings={
                    'async_insert': 1,
                    'wait_for_async_insert': 0,
                }
            )

            logger.info(f"Stored {len(trades)} trades to ClickHouse")

        except Exception as e:
            logger.error(f"Failed to store trades: {e}")
            raise

    async def store_quality_report(self, report: dict):
        """Store quality report in ClickHouse."""
        if not self.client:
            return

        try:
            ts = datetime.fromisoformat(report["timestamp"].replace("Z", "+00:00"))

            report_json = json.dumps(report)

            self.client.insert(
                table=self.table_quality,
                data=[[
                    report.get("report_id", ""),
                    ts,
                    report["venue"],
                    report["window_minutes"],
                    report["metrics"]["total_records"],
                    report["metrics"]["valid_records"],
                    report["metrics"]["duplicate_records"],
                    report["metrics"]["invalid_records"],
                    float(report["quality_score"]),
                    report_json,
                ]],
                column_names=[
                    "report_id", "timestamp", "venue", "window_minutes",
                    "total_records", "valid_records", "duplicate_records",
                    "invalid_records", "quality_score", "report_data"
                ],
            )

            logger.info(
                "Stored quality report",
                venue=report["venue"],
                quality_score=report["quality_score"]
            )

        except Exception as e:
            logger.error(f"Failed to store quality report: {e}")
            raise

