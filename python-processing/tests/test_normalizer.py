"""Unit tests for trade normalization module."""

import pytest
from datetime import datetime, timezone, timedelta
from decimal import Decimal
from unittest.mock import Mock, patch

from market_processor.normalization import Normalizer, UnifiedTradeSchema


@pytest.fixture
def normalizer():
    """Create a normalizer instance for testing."""
    with patch.dict("os.environ", {
        "TRADING_SYMBOL": "ETH/USDC",
        "CEX_CONFIRMATIONS": "999",
        "TIMESTAMP_MS_THRESHOLD": "10000000000",
    }):
        return Normalizer()


@pytest.fixture
def raw_binance_trade():
    """Create a raw Binance trade."""
    return {
        "event_id": "binance_123456_1704067200000",
        "timestamp": "2024-01-01T00:00:00Z",
        "venue": "binance",
        "symbol": "ETHUSDC",
        "trade_id": "123456",
        "price": "2345.67",
        "volume": "1.234567",
        "side": "buy",
        "buyer_order_id": 789,
        "seller_order_id": 456,
        "is_buyer_maker": False,
        "ingestion_timestamp": datetime.now(timezone.utc),
    }


@pytest.fixture
def raw_uniswap_trade():
    """Create a raw Uniswap trade."""
    return {
        "event_id": "uniswap_v3_18000000_0xabc123_0",
        "timestamp": "2024-01-01T00:00:00Z",
        "venue": "uniswap_v3",
        "pool_address": "0x88e6a0c2ddd26feeb64f039a2c41296fcb3f5640",
        "price": "2350.50",
        "volume": "0.5",
        "side": "buy",
        "amount0": "1175.25",
        "amount1": "-0.5",
        "block_number": 18000000,
        "transaction_hash": "0xabc123def456",
        "log_index": 0,
        "sender": "0xsender",
        "recipient": "0xrecipient",
        "sqrt_price_x96": "123456789",
        "tick": 100,
        "confirmations": 12,
        "confirmation_status": "finalized",
        "ingestion_timestamp": datetime.now(timezone.utc),
    }


class TestNormalizer:
    """Test cases for the Normalizer class."""

    @pytest.mark.asyncio
    async def test_normalize_binance_trade(self, normalizer, raw_binance_trade):
        """Test normalization of Binance trade."""
        normalized = await normalizer.normalize(raw_binance_trade, "binance")

        assert normalized["venue"] == "binance"
        assert normalized["symbol"] == "ETH/USDC"
        assert normalized["price"] == "2345.67"
        assert normalized["volume"] == "1.234567"
        assert normalized["side"] == "buy"
        assert normalized["trade_type"] == "cex"
        assert normalized["venue_trade_id"] == "123456"
        assert normalized["confirmations"] == 999
        assert normalized["confirmation_status"] == "finalized"
        assert "timestamp" in normalized
        assert "timestamp_ms" in normalized
        assert "value_usd" in normalized
        assert "latency_ms" in normalized
        assert "content_hash" in normalized
        assert "raw_data" in normalized
        assert normalized["raw_data"]["buyer_order_id"] == 789
        assert normalized["raw_data"]["seller_order_id"] == 456
        assert normalized["raw_data"]["is_buyer_maker"] == False

    @pytest.mark.asyncio
    async def test_normalize_uniswap_trade(self, normalizer, raw_uniswap_trade):
        """Test normalization of Uniswap trade."""
        normalized = await normalizer.normalize(raw_uniswap_trade, "uniswap_v3")

        assert normalized["venue"] == "uniswap_v3"
        assert normalized["symbol"] == "ETH/USDC"
        assert normalized["price"] == "2350.50"
        assert normalized["volume"] == "0.5"
        assert normalized["side"] == "buy"
        assert normalized["trade_type"] == "dex"
        assert normalized["venue_trade_id"] == "0xabc123def456_0"
        assert normalized["confirmations"] == 12
        assert normalized["confirmation_status"] == "finalized"
        assert "raw_data" in normalized
        assert normalized["raw_data"]["pool_address"] == raw_uniswap_trade["pool_address"]
        assert normalized["raw_data"]["sender"] == "0xsender"
        assert normalized["raw_data"]["recipient"] == "0xrecipient"
        assert normalized["raw_data"]["amount0"] == "1175.25"
        assert normalized["raw_data"]["amount1"] == "-0.5"
        assert normalized["raw_data"]["block_number"] == 18000000
        assert normalized["raw_data"]["transaction_hash"] == "0xabc123def456"

    @pytest.mark.asyncio
    async def test_value_usd_calculation(self, normalizer, raw_binance_trade):
        """Test USD value calculation."""
        normalized = await normalizer.normalize(raw_binance_trade, "binance")

        price = Decimal("2345.67")
        volume = Decimal("1.234567")
        expected_value = str((price * volume).quantize(Decimal("0.01")))

        assert normalized["value_usd"] == expected_value

    @pytest.mark.asyncio
    async def test_timestamp_parsing_iso(self, normalizer, raw_binance_trade):
        """Test ISO timestamp parsing."""
        raw_binance_trade["timestamp"] = "2024-01-01T12:30:45.123Z"
        normalized = await normalizer.normalize(raw_binance_trade, "binance")

        assert "2024-01-01T12:30:45.123Z" in normalized["timestamp"]

        assert normalized["timestamp_ms"] == 1704112245123

    @pytest.mark.asyncio
    async def test_timestamp_parsing_iso_no_ms(self, normalizer, raw_binance_trade):
        """Test ISO timestamp parsing without milliseconds."""
        raw_binance_trade["timestamp"] = "2024-01-01T12:30:45Z"
        normalized = await normalizer.normalize(raw_binance_trade, "binance")

        assert "2024-01-01T12:30:45" in normalized["timestamp"]

        assert normalized["timestamp_ms"] == 1704112245000

    @pytest.mark.asyncio
    async def test_timestamp_parsing_unix(self, normalizer, raw_binance_trade):
        """Test Unix timestamp parsing."""
        raw_binance_trade["timestamp"] = 1704067200
        normalized = await normalizer.normalize(raw_binance_trade, "binance")

        assert normalized["timestamp_ms"] == 1704067200000

    @pytest.mark.asyncio
    async def test_timestamp_parsing_unix_ms(self, normalizer, raw_binance_trade):
        """Test Unix millisecond timestamp parsing."""
        raw_binance_trade["timestamp"] = 1704067200123
        normalized = await normalizer.normalize(raw_binance_trade, "binance")

        assert normalized["timestamp_ms"] == 1704067200123

    @pytest.mark.asyncio
    async def test_timestamp_parsing_datetime(self, normalizer, raw_binance_trade):
        """Test datetime object timestamp."""
        dt = datetime(2024, 1, 1, 12, 30, 45, 123000, tzinfo=timezone.utc)
        raw_binance_trade["timestamp"] = dt
        normalized = await normalizer.normalize(raw_binance_trade, "binance")

        assert normalized["timestamp_ms"] == 1704112245123

    @pytest.mark.asyncio
    async def test_kafka_metadata_included(self, normalizer, raw_binance_trade):
        """Test Kafka metadata is included when present."""
        raw_binance_trade["_topic"] = "raw.trades.binance"
        raw_binance_trade["_partition"] = 0
        raw_binance_trade["_offset"] = 12345
        raw_binance_trade["_timestamp"] = 1704067200500

        normalized = await normalizer.normalize(raw_binance_trade, "binance")

        assert "kafka_metadata" in normalized
        assert normalized["kafka_metadata"]["topic"] == "raw.trades.binance"
        assert normalized["kafka_metadata"]["partition"] == 0
        assert normalized["kafka_metadata"]["offset"] == 12345
        assert normalized["kafka_metadata"]["kafka_timestamp"] == 1704067200500

    @pytest.mark.asyncio
    async def test_content_hash_generation(self, normalizer, raw_binance_trade):
        """Test content hash is generated consistently."""
        normalized1 = await normalizer.normalize(raw_binance_trade, "binance")
        normalized2 = await normalizer.normalize(raw_binance_trade, "binance")


        assert normalized1["content_hash"] == normalized2["content_hash"]
        assert len(normalized1["content_hash"]) == 16

    @pytest.mark.asyncio
    async def test_content_hash_different_trades(self, normalizer, raw_binance_trade):
        """Test content hash is different for different trades."""
        normalized1 = await normalizer.normalize(raw_binance_trade, "binance")

        raw_binance_trade["trade_id"] = "999999"
        raw_binance_trade["price"] = "3000.00"
        normalized2 = await normalizer.normalize(raw_binance_trade, "binance")

        assert normalized1["content_hash"] != normalized2["content_hash"]

    @pytest.mark.asyncio
    async def test_latency_calculation(self, normalizer, raw_binance_trade):
        """Test latency calculation."""

        past_time = datetime.now(timezone.utc) - timedelta(seconds=1)
        raw_binance_trade["timestamp"] = past_time.isoformat()

        normalized = await normalizer.normalize(raw_binance_trade, "binance")


        assert 900 <= normalized["latency_ms"] <= 1500

    @pytest.mark.asyncio
    async def test_zero_latency_for_future_timestamp(self, normalizer, raw_binance_trade):
        """Test latency is 0 for future timestamps."""

        future_time = datetime.now(timezone.utc) + timedelta(seconds=10)
        raw_binance_trade["timestamp"] = future_time.isoformat()

        normalized = await normalizer.normalize(raw_binance_trade, "binance")


        assert normalized["latency_ms"] == 0

    @pytest.mark.asyncio
    async def test_invalid_venue_raises_error(self, normalizer, raw_binance_trade):
        """Test invalid venue raises error."""
        with pytest.raises(ValueError, match="Unknown venue"):
            await normalizer.normalize(raw_binance_trade, "invalid_venue")

    @pytest.mark.asyncio
    async def test_normalization_error_tracking(self, normalizer, raw_binance_trade):
        """Test error tracking in statistics."""
        del raw_binance_trade["event_id"]

        try:
            await normalizer.normalize(raw_binance_trade, "binance")
        except:
            pass

        stats = normalizer.get_stats()
        assert stats["normalization_errors"] == 1

    @pytest.mark.asyncio
    async def test_uniswap_default_values(self, normalizer):
        """Test Uniswap normalization with minimal data."""
        minimal_uniswap = {
            "event_id": "uniswap_v3_123",
            "timestamp": "2024-01-01T00:00:00Z",
            "price": "2000",
            "volume": "1",
            "transaction_hash": "0xabc",
            "log_index": 0,
        }

        normalized = await normalizer.normalize(minimal_uniswap, "uniswap_v3")

        assert normalized["confirmations"] == 0
        assert normalized["confirmation_status"] == "unknown"
        assert normalized["side"] == "unknown"

    def test_get_stats(self, normalizer):
        """Test statistics tracking."""
        stats = normalizer.get_stats()
        assert stats["total_normalized"] == 0
        assert stats["binance_normalized"] == 0
        assert stats["uniswap_normalized"] == 0
        assert stats["normalization_errors"] == 0
        assert stats["error_rate"] == 0

    @pytest.mark.asyncio
    async def test_stats_update_after_normalization(self, normalizer, raw_binance_trade, raw_uniswap_trade):
        """Test statistics update after normalization."""
        await normalizer.normalize(raw_binance_trade, "binance")
        await normalizer.normalize(raw_uniswap_trade, "uniswap_v3")

        stats = normalizer.get_stats()
        assert stats["total_normalized"] == 2
        assert stats["binance_normalized"] == 1
        assert stats["uniswap_normalized"] == 1
        assert stats["error_rate"] == 0


class TestUnifiedTradeSchema:
    """Test cases for UnifiedTradeSchema class."""

    @pytest.fixture
    def schema(self):
        """Create schema instance."""
        return UnifiedTradeSchema()

    def test_schema_structure(self, schema):
        """Test schema has correct structure."""
        schema_def = schema.get_schema()

        required_fields = [
            "event_id", "timestamp", "timestamp_ms", "venue",
            "symbol", "price", "volume", "value_usd", "side",
            "trade_type", "venue_trade_id", "ingestion_timestamp",
            "latency_ms", "content_hash", "raw_data"
        ]

        for field in required_fields:
            assert field in schema_def
            assert schema_def[field]["required"] == True


        optional_fields = ["quality_score", "kafka_metadata"]
        for field in optional_fields:
            assert field in schema_def
            assert schema_def[field]["required"] == False

    def test_validate_valid_trade(self, schema):
        """Test validation of valid trade."""
        trade = schema.get_example()
        assert schema.validate(trade)

    def test_validate_missing_required_field(self, schema):
        """Test validation fails for missing required field."""
        trade = schema.get_example()
        del trade["event_id"]

        with pytest.raises(ValueError, match="Missing required field"):
            schema.validate(trade)

    def test_validate_invalid_enum_venue(self, schema):
        """Test validation fails for invalid enum value."""
        trade = schema.get_example()
        trade["venue"] = "invalid_venue"

        with pytest.raises(ValueError, match="not in allowed values"):
            schema.validate(trade)

    def test_validate_invalid_enum_side(self, schema):
        """Test validation fails for invalid side."""
        trade = schema.get_example()
        trade["side"] = "invalid"

        with pytest.raises(ValueError, match="not in allowed values"):
            schema.validate(trade)

    def test_validate_invalid_enum_trade_type(self, schema):
        """Test validation fails for invalid trade_type."""
        trade = schema.get_example()
        trade["trade_type"] = "invalid"

        with pytest.raises(ValueError, match="not in allowed values"):
            schema.validate(trade)

    def test_validate_invalid_type(self, schema):
        """Test validation fails for wrong type."""
        trade = schema.get_example()
        trade["timestamp_ms"] = "not_an_integer"

        with pytest.raises(ValueError, match="wrong type"):
            schema.validate(trade)

    def test_validate_quality_score_range(self, schema):
        """Test quality score range validation."""
        trade = schema.get_example()


        trade["quality_score"] = 0.5
        assert schema.validate(trade)


        trade["quality_score"] = 1.5
        with pytest.raises(ValueError, match="above maximum"):
            schema.validate(trade)


        trade["quality_score"] = -0.1
        with pytest.raises(ValueError, match="below minimum"):
            schema.validate(trade)

    def test_validate_nullable_field(self, schema):
        """Test nullable field validation."""
        trade = schema.get_example()
        trade["quality_score"] = 0.0
        assert schema.validate(trade)

        # event_id cannot be None
        trade = schema.get_example()
        trade["event_id"] = None
        with pytest.raises(ValueError, match="cannot be null"):
            schema.validate(trade)

    def test_validate_optional_field_missing(self, schema):
        """Test optional fields can be missing."""
        trade = schema.get_example()


        del trade["quality_score"]
        del trade["kafka_metadata"]
        assert schema.validate(trade)

    def test_get_example_is_valid(self, schema):
        """Test the example trade is valid."""
        example = schema.get_example()
        assert schema.validate(example)

    def test_schema_field_types(self, schema):
        """Test schema field type definitions."""
        schema_def = schema.get_schema()

        # String fields
        string_fields = ["event_id", "timestamp", "venue", "symbol", "price", "volume", "side"]
        for field in string_fields:
            assert schema_def[field]["type"] == "string"

        # Integer fields
        integer_fields = ["timestamp_ms", "latency_ms"]
        for field in integer_fields:
            assert schema_def[field]["type"] == "integer"

        # Number fields (float)
        assert schema_def["quality_score"]["type"] == "number"

        # Object fields
        object_fields = ["raw_data", "kafka_metadata"]
        for field in object_fields:
            assert schema_def[field]["type"] == "object"

    def test_schema_enums(self, schema):
        """Test schema enum definitions."""
        schema_def = schema.get_schema()

        assert schema_def["venue"]["enum"] == ["binance", "uniswap_v3"]
        assert schema_def["side"]["enum"] == ["buy", "sell", "unknown"]
        assert schema_def["trade_type"]["enum"] == ["cex", "dex"]

    def test_type_checking_helper(self, schema):
        """Test type checking helper method."""
        assert schema._check_type("test", "string")
        assert schema._check_type(123, "integer")
        assert schema._check_type(123.45, "number")
        assert schema._check_type(True, "boolean")
        assert schema._check_type({}, "object")
        assert schema._check_type([], "array")

        assert not schema._check_type(123, "string")
        assert not schema._check_type("test", "integer")