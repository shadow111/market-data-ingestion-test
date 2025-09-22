"""Data normalization module."""

import os
import hashlib
from datetime import datetime, timezone
from decimal import Decimal

import structlog

from .schemas import UnifiedTradeSchema

logger = structlog.get_logger()


class Normalizer:
    """Normalizes trade data from different venues to unified schema."""

    def __init__(self):
        """Initialize normalizer."""
        self.schema = UnifiedTradeSchema()
        self.stats = {
            "binance_normalized": 0,
            "uniswap_normalized": 0,
            "normalization_errors": 0,
        }

        # Configuration from environment
        self.trading_symbol = os.getenv("TRADING_SYMBOL", "ETH/USDC")
        self.cex_confirmations = int(os.getenv("CEX_CONFIRMATIONS", "999"))
        self.timestamp_ms_threshold = float(os.getenv("TIMESTAMP_MS_THRESHOLD", "10000000000"))

    async def normalize(self, raw_trade: dict, venue: str) -> dict:
        """Normalize raw trade to unified schema."""
        try:
            if venue == "binance":
                normalized = self._normalize_binance(raw_trade)
                self.stats["binance_normalized"] += 1
            elif venue == "uniswap_v3":
                normalized = self._normalize_uniswap(raw_trade)
                self.stats["uniswap_normalized"] += 1
            else:
                raise ValueError(f"Unknown venue: {venue}")

            # Add computed fields
            normalized = self._add_computed_fields(normalized, raw_trade)

            # Validate against schema
            self.schema.validate(normalized)

            return normalized

        except Exception as e:
            self.stats["normalization_errors"] += 1
            logger.error(
                "Normalization failed",
                venue=venue,
                event_id=raw_trade.get("event_id"),
                error=str(e),
            )
            raise
    def _format_timestamp_iso8601z(self, dt: datetime) -> str:
        """Format datetime to ISO8601 with Z suffix and milliseconds."""
        # Ensure UTC
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        elif dt.tzinfo != timezone.utc:
            dt = dt.astimezone(timezone.utc)

        # Format with milliseconds and Z suffix
        return dt.strftime('%Y-%m-%dT%H:%M:%S.%f')[:-3] + 'Z'

    def _normalize_binance(self, raw_trade: dict) -> dict:
        """Normalize Binance trade to unified schema."""
        # Parse timestamp
        timestamp = self._parse_timestamp(raw_trade.get("timestamp"))

        # Create normalized trade
        normalized = {
            "event_id": raw_trade.get("event_id"),
            "timestamp": timestamp.strftime('%Y-%m-%dT%H:%M:%S.%f')[:-3] + 'Z',
            "timestamp_ms": int(timestamp.timestamp() * 1000),
            "venue": "binance",
            "symbol": self.trading_symbol,
            "price": str(raw_trade.get("price")),
            "volume": str(raw_trade.get("volume")),
            "side": raw_trade.get("side", "unknown"),
            "trade_type": "cex",
            "venue_trade_id": str(raw_trade.get("trade_id")),
            "confirmations": self.cex_confirmations,
            "confirmation_status": "finalized",  # Always finalized for CEX
            "raw_data": {
                "buyer_order_id": raw_trade.get("buyer_order_id"),
                "seller_order_id": raw_trade.get("seller_order_id"),
                "is_buyer_maker": raw_trade.get("is_buyer_maker"),
            },
        }

        return normalized

    def _normalize_uniswap(self, raw_trade: dict) -> dict:
        """Normalize Uniswap trade to unified schema."""
        # Parse timestamp
        timestamp = self._parse_timestamp(raw_trade.get("timestamp"))

        # Calculate USD value from amount1 (USDC amount)
        amount1 = str(raw_trade.get("amount1", "0")).replace("-", "")

        normalized = {
            "event_id": raw_trade.get("event_id"),
            "timestamp": timestamp.strftime('%Y-%m-%dT%H:%M:%S.%f')[:-3] + 'Z',
            "timestamp_ms": int(timestamp.timestamp() * 1000),
            "venue": "uniswap_v3",
            "symbol": self.trading_symbol,
            "price": str(raw_trade.get("price")),
            "volume": str(raw_trade.get("volume")),
            "side": raw_trade.get("side", "unknown"),
            "trade_type": "dex",
            "venue_trade_id": f"{raw_trade.get('transaction_hash')}_{raw_trade.get('log_index')}",
            "confirmations": raw_trade.get("confirmations", 0),
            "confirmation_status": raw_trade.get("confirmation_status", "unknown"),
            "raw_data": {
                "pool_address": raw_trade.get("pool_address"),
                "sender": raw_trade.get("sender"),
                "recipient": raw_trade.get("recipient"),
                "amount0": raw_trade.get("amount0"),
                "amount1": raw_trade.get("amount1"),
                "sqrt_price_x96": raw_trade.get("sqrt_price_x96"),
                "tick": raw_trade.get("tick"),
                "block_number": raw_trade.get("block_number"),
                "transaction_hash": raw_trade.get("transaction_hash"),
                "log_index": raw_trade.get("log_index"),
                "confirmations": raw_trade.get("confirmations"),
                "confirmation_status": raw_trade.get("confirmation_status"),
            },
        }

        return normalized

    def _parse_timestamp(self, timestamp) -> datetime:
        """Parse timestamp to datetime object."""
        if isinstance(timestamp, datetime):
            if timestamp.tzinfo is None:
                return timestamp.replace(tzinfo=timezone.utc)
            return timestamp

        if isinstance(timestamp, str):
            # ISO format
            if "T" in timestamp:
                return datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
            # Unix timestamp as string
            try:
                ts_float = float(timestamp)
                if ts_float > self.timestamp_ms_threshold:  # Milliseconds
                    return datetime.fromtimestamp(ts_float / 1000, tz=timezone.utc)
                return datetime.fromtimestamp(ts_float, tz=timezone.utc)
            except ValueError:
                pass

        if isinstance(timestamp, (int, float)):
            if timestamp > self.timestamp_ms_threshold:  # Milliseconds
                return datetime.fromtimestamp(timestamp / 1000, tz=timezone.utc)
            return datetime.fromtimestamp(timestamp, tz=timezone.utc)

        # Default to now if we can't parse
        logger.warning(f"Could not parse timestamp: {timestamp}")
        return datetime.now(timezone.utc)

    def _add_computed_fields(self, normalized: dict, raw_trade: dict) -> dict:
        """Add computed fields to normalized trade."""
        # Calculate value in USD
        try:
            price = Decimal(normalized["price"])
            volume = Decimal(normalized["volume"])
            value_usd = price * volume
            normalized["value_usd"] = str(value_usd.quantize(Decimal("0.01")))
        except Exception:
            normalized["value_usd"] = "0"

        # Add ingestion metadata
        normalized["ingestion_timestamp"] = datetime.now(timezone.utc).isoformat()

        # Calculate latency
        try:
            trade_time = datetime.fromisoformat(normalized["timestamp"])
            ingestion_time = datetime.now(timezone.utc)
            latency_ms = int((ingestion_time - trade_time).total_seconds() * 1000)
            normalized["latency_ms"] = max(0, latency_ms)  # Ensure non-negative
        except Exception:
            normalized["latency_ms"] = 0

        # Add metadata from Kafka message if present
        if "_partition" in raw_trade:
            normalized["kafka_metadata"] = {
                "topic": raw_trade.get("_topic"),
                "partition": raw_trade.get("_partition"),
                "offset": raw_trade.get("_offset"),
                "kafka_timestamp": raw_trade.get("_timestamp"),
            }

        # Generate content hash for the normalized trade
        content_for_hash = f"{normalized['venue']}|{normalized['venue_trade_id']}|{normalized['price']}|{normalized['volume']}"
        normalized["content_hash"] = hashlib.sha256(
            content_for_hash.encode()
        ).hexdigest()[:16]

        return normalized

    def get_stats(self) -> dict:
        """Get normalization statistics."""
        total = (
            self.stats["binance_normalized"]
            + self.stats["uniswap_normalized"]
        )

        return {
            "total_normalized": total,
            "binance_normalized": self.stats["binance_normalized"],
            "uniswap_normalized": self.stats["uniswap_normalized"],
            "normalization_errors": self.stats["normalization_errors"],
            "error_rate": (
                self.stats["normalization_errors"] / max(total, 1) * 100
            ),
        }