"""Unified schema definitions for normalized data."""

from typing import Dict, Optional, Any
from dataclasses import dataclass, asdict
from datetime import datetime


@dataclass
class UnifiedTradeSchema:
    """Unified trade schema for all venues."""

    def get_schema(self) -> Dict[str, Any]:
        """Get the unified trade schema definition."""
        return {
            "event_id": {
                "type": "string",
                "required": True,
                "description": "Unique identifier for the trade event",
            },
            "timestamp": {
                "type": "string",
                "required": True,
                "format": "iso8601",
                "description": "Trade timestamp in ISO format",
            },
            "timestamp_ms": {
                "type": "integer",
                "required": True,
                "description": "Trade timestamp in milliseconds since epoch",
            },
            "venue": {
                "type": "string",
                "required": True,
                "enum": ["binance", "uniswap_v3"],
                "description": "Trading venue",
            },
            "symbol": {
                "type": "string",
                "required": True,
                "description": "Trading pair symbol (ETH/USDC)",
            },
            "price": {
                "type": "string",
                "required": True,
                "description": "Trade price as decimal string for precision",
            },
            "volume": {
                "type": "string",
                "required": True,
                "description": "ETH amount as decimal string",
            },
            "value_usd": {
                "type": "string",
                "required": True,
                "description": "USD value of the trade",
            },
            "side": {
                "type": "string",
                "required": True,
                "enum": ["buy", "sell", "unknown"],
                "description": "Trade side",
            },
            "trade_type": {
                "type": "string",
                "required": True,
                "enum": ["cex", "dex"],
                "description": "Exchange type",
            },
            "venue_trade_id": {
                "type": "string",
                "required": True,
                "description": "Venue-specific trade identifier",
            },
            "ingestion_timestamp": {
                "type": "string",
                "required": True,
                "format": "iso8601",
                "description": "When the trade was ingested",
            },
            "latency_ms": {
                "type": "integer",
                "required": True,
                "description": "Ingestion latency in milliseconds",
            },
            "quality_score": {
                "type": "number",
                "required": False,
                "nullable": True,
                "min": 0.0,
                "max": 1.0,
                "description": "Data quality score",
            },
            "content_hash": {
                "type": "string",
                "required": True,
                "description": "Hash of trade content for integrity",
            },
            "raw_data": {
                "type": "object",
                "required": True,
                "description": "Original venue-specific data for audit",
            },
            "kafka_metadata": {
                "type": "object",
                "required": False,
                "description": "Kafka message metadata",
            },
        }

    def validate(self, trade: dict) -> bool:
        """Validate a trade against the unified schema."""
        schema = self.get_schema()
        errors = []

        for field, definition in schema.items():
            # Check required fields
            if definition.get("required", False):
                if field not in trade:
                    errors.append(f"Missing required field: {field}")
                    continue

            # Skip optional fields that are not present
            if field not in trade:
                continue

            value = trade[field]

            # Check nullable
            if value is None and not definition.get("nullable", False):
                errors.append(f"Field {field} cannot be null")
                continue

            # Type checking
            expected_type = definition.get("type")
            if expected_type:
                if not self._check_type(value, expected_type):
                    errors.append(
                        f"Field {field} has wrong type: expected {expected_type}"
                    )

            # Enum checking
            if "enum" in definition and value not in definition["enum"]:
                errors.append(
                    f"Field {field} value '{value}' not in allowed values: {definition['enum']}"
                )

            # Range checking for numbers
            if expected_type == "number" and value is not None:
                if "min" in definition and value < definition["min"]:
                    errors.append(
                        f"Field {field} value {value} below minimum {definition['min']}"
                    )
                if "max" in definition and value > definition["max"]:
                    errors.append(
                        f"Field {field} value {value} above maximum {definition['max']}"
                    )

        if errors:
            raise ValueError(f"Schema validation failed: {', '.join(errors)}")

        return True

    def _check_type(self, value: Any, expected_type: str) -> bool:
        """Check if value matches expected type."""
        type_map = {
            "string": str,
            "integer": int,
            "number": (int, float),
            "boolean": bool,
            "object": dict,
            "array": list,
        }

        if expected_type in type_map:
            return isinstance(value, type_map[expected_type])

        return True

    def get_example(self) -> dict:
        """Get an example normalized trade."""
        return {
            "event_id": "binance_123456_1704067200000",
            "timestamp": "2024-01-01T00:00:00Z",
            "timestamp_ms": 1704067200000,
            "venue": "binance",
            "symbol": "ETH/USDC",
            "price": "2345.67",
            "volume": "1.23456789",
            "value_usd": "2896.35",
            "side": "buy",
            "trade_type": "cex",
            "venue_trade_id": "123456",
            "ingestion_timestamp": "2024-01-01T00:00:01Z",
            "latency_ms": 1000,
            "quality_score": 0.95,
            "content_hash": "a1b2c3d4e5f6",
            "raw_data": {
                "buyer_order_id": 789,
                "seller_order_id": 456,
                "is_buyer_maker": False,
            },
            "kafka_metadata": {
                "topic": "raw.trades.binance",
                "partition": 0,
                "offset": 12345,
                "kafka_timestamp": 1704067200500,
            },
        }