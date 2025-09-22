"""Unit tests for trade validation module."""

import pytest
from datetime import datetime, timezone, timedelta
from decimal import Decimal
from unittest.mock import Mock, patch, AsyncMock

from market_processor.validation import Validator, ValidationResult, DuplicateDetector, ValidationRules


@pytest.fixture
def validator():
    """Create a validator instance for testing."""
    with patch.dict("os.environ", {
        "PRICE_MIN": "100",
        "PRICE_MAX": "10000",
        "PRICE_MAX_DEVIATION_PERCENT": "50",
        "VOLUME_MIN": "0.0001",
        "VOLUME_MAX": "10000",
        "TIMESTAMP_CLOCK_SKEW_SECONDS": "60",
        "TIMESTAMP_MS_THRESHOLD": "10000000000",
        "UNISWAP_POOL_ADDRESS": "0x88e6a0c2ddd26feeb64f039a2c41296fcb3f5640",
        "UNISWAP_MIN_BLOCK_NUMBER": "17000000",
        "TRADING_SYMBOL": "ETH/USDC",
        "ETH_DECIMAL_PLACES": "18",
        "USDC_DECIMAL_PLACES": "6",
    }):
        return Validator()


@pytest.fixture
def valid_binance_trade():
    """Create a valid Binance trade for testing."""
    return {
        "event_id": "binance_123456_1704067200000",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "venue": "binance",
        "symbol": "ETHUSDC",
        "trade_id": "123456",
        "price": "2345.67",
        "volume": "1.234567",
        "side": "buy",
        "buyer_order_id": 789,
        "seller_order_id": 456,
        "is_buyer_maker": False,
    }


@pytest.fixture
def valid_uniswap_trade():
    """Create a valid Uniswap trade for testing."""
    return {
        "event_id": "uniswap_v3_18000000_0xabc123_0",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "venue": "uniswap_v3",
        "symbol": "ETH/USDC",
        "pool_address": "0x88e6a0c2ddd26feeb64f039a2c41296fcb3f5640",
        "price": "2350.50",
        "volume": "0.5",
        "side": "buy",  # amount1 is negative (ETH out) means buy
        "amount0": "1175.25",  # USDC amount
        "amount1": "-0.5",      # ETH amount (negative means ETH out, user is buying ETH)
        "block_number": 18000000,
        "transaction_hash": "0x" + "a" * 64,
        "log_index": 0,
        "confirmations": 12,
        "confirmation_status": "finalized",
    }


class TestValidator:
    """Test cases for the Validator class."""

    @pytest.mark.asyncio
    async def test_validate_valid_binance_trade(self, validator, valid_binance_trade):
        """Test validation of a valid Binance trade."""
        result = await validator.validate_trade(valid_binance_trade, "binance")

        assert result.is_valid
        assert not result.is_duplicate
        assert len(result.errors) == 0
        assert len(result.warnings) == 0

    @pytest.mark.asyncio
    async def test_validate_valid_uniswap_trade(self, validator, valid_uniswap_trade):
        """Test validation of a valid Uniswap trade."""
        result = await validator.validate_trade(valid_uniswap_trade, "uniswap_v3")

        assert result.is_valid
        assert not result.is_duplicate
        assert len(result.errors) == 0

    @pytest.mark.asyncio
    async def test_missing_required_fields(self, validator):
        """Test validation fails for missing required fields."""
        trade = {"venue": "binance"}
        result = await validator.validate_trade(trade, "binance")

        assert not result.is_valid
        assert "Missing required field" in str(result.errors)

    @pytest.mark.asyncio
    async def test_price_too_low(self, validator, valid_binance_trade):
        """Test validation fails for price below minimum."""
        valid_binance_trade["price"] = "50"
        result = await validator.validate_trade(valid_binance_trade, "binance")

        assert not result.is_valid
        assert any("Price too low" in error for error in result.errors)

    @pytest.mark.asyncio
    async def test_price_too_high(self, validator, valid_binance_trade):
        """Test validation fails for price above maximum."""
        valid_binance_trade["price"] = "50000"
        result = await validator.validate_trade(valid_binance_trade, "binance")

        assert not result.is_valid
        assert any("Price too high" in error for error in result.errors)

    @pytest.mark.asyncio
    async def test_volume_too_low(self, validator, valid_binance_trade):
        """Test validation fails for volume below minimum."""
        valid_binance_trade["volume"] = "0.00001"
        result = await validator.validate_trade(valid_binance_trade, "binance")

        assert not result.is_valid
        assert any("Volume too low" in error for error in result.errors)

    @pytest.mark.asyncio
    async def test_volume_too_high(self, validator, valid_binance_trade):
        """Test validation fails for volume above maximum."""
        valid_binance_trade["volume"] = "20000"
        result = await validator.validate_trade(valid_binance_trade, "binance")

        assert not result.is_valid
        assert any("Volume too high" in error for error in result.errors)

    @pytest.mark.asyncio
    async def test_negative_volume(self, validator, valid_binance_trade):
        """Test validation fails for negative volume."""
        valid_binance_trade["volume"] = "-1.0"
        result = await validator.validate_trade(valid_binance_trade, "binance")

        assert not result.is_valid
        assert any("Volume cannot be negative" in error for error in result.errors)

    @pytest.mark.asyncio
    async def test_future_timestamp(self, validator, valid_binance_trade):
        """Test validation fails for future timestamps beyond clock skew."""
        future_time = datetime.now(timezone.utc) + timedelta(seconds=120)
        valid_binance_trade["timestamp"] = future_time.isoformat()
        result = await validator.validate_trade(valid_binance_trade, "binance")

        assert not result.is_valid
        assert any("Timestamp in future" in error for error in result.errors)

    @pytest.mark.asyncio
    async def test_timestamp_within_clock_skew(self, validator, valid_binance_trade):
        """Test validation passes for timestamp within clock skew."""
        future_time = datetime.now(timezone.utc) + timedelta(seconds=30)
        valid_binance_trade["timestamp"] = future_time.isoformat()
        result = await validator.validate_trade(valid_binance_trade, "binance")

        assert result.is_valid

    @pytest.mark.asyncio
    async def test_price_deviation_warning(self, validator, valid_binance_trade):
        """Test large price deviation generates warning."""
        # Set initial price
        await validator.validate_trade(valid_binance_trade, "binance")

        # Create trade with large deviation
        valid_binance_trade["price"] = "4000"
        result = await validator.validate_trade(valid_binance_trade, "binance")

        assert result.is_valid
        assert any("Large price deviation" in warning for warning in result.warnings)

    @pytest.mark.asyncio
    async def test_invalid_side(self, validator, valid_binance_trade):
        """Test validation fails for invalid side."""
        valid_binance_trade["side"] = "invalid"
        result = await validator.validate_trade(valid_binance_trade, "binance")

        assert not result.is_valid
        assert any("Invalid side" in error for error in result.errors)

    @pytest.mark.asyncio
    async def test_uniswap_missing_fields(self, validator):
        """Test Uniswap validation fails for missing specific fields."""
        trade = {
            "event_id": "test",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "venue": "uniswap_v3",
            "price": "2000",
            "volume": "1",
        }
        result = await validator.validate_trade(trade, "uniswap_v3")

        assert not result.is_valid
        assert any("Missing Uniswap field" in error for error in result.errors)

    @pytest.mark.asyncio
    async def test_invalid_transaction_hash(self, validator, valid_uniswap_trade):
        """Test validation fails for invalid transaction hash format."""
        valid_uniswap_trade["transaction_hash"] = "invalid"
        result = await validator.validate_trade(valid_uniswap_trade, "uniswap_v3")

        assert not result.is_valid
        assert any("Invalid transaction hash" in error for error in result.errors)

    @pytest.mark.asyncio
    async def test_wrong_pool_address(self, validator, valid_uniswap_trade):
        """Test validation fails for wrong pool address."""
        valid_uniswap_trade["pool_address"] = "0x1234567890123456789012345678901234567890"
        result = await validator.validate_trade(valid_uniswap_trade, "uniswap_v3")

        assert not result.is_valid
        assert any("Unexpected pool address" in error for error in result.errors)

    @pytest.mark.asyncio
    async def test_old_block_number(self, validator, valid_uniswap_trade):
        """Test validation fails for block number too old."""
        valid_uniswap_trade["block_number"] = 16000000
        result = await validator.validate_trade(valid_uniswap_trade, "uniswap_v3")

        assert not result.is_valid
        assert any("Block number too old" in error for error in result.errors)

    @pytest.mark.asyncio
    async def test_invalid_confirmation_status(self, validator, valid_uniswap_trade):
        """Test validation fails for invalid confirmation status."""
        valid_uniswap_trade["confirmation_status"] = "invalid_status"
        result = await validator.validate_trade(valid_uniswap_trade, "uniswap_v3")

        assert not result.is_valid
        assert any("Invalid confirmation status" in error for error in result.errors)

    @pytest.mark.asyncio
    async def test_uniswap_side_consistency_buy(self, validator, valid_uniswap_trade):
        """Test Uniswap side consistency for buy trades."""
        # amount1 negative (ETH out) should be buy
        valid_uniswap_trade["amount1"] = "-1.0"
        valid_uniswap_trade["side"] = "sell"  # Wrong side
        result = await validator.validate_trade(valid_uniswap_trade, "uniswap_v3")

        assert not result.is_valid
        assert any("Side should be 'buy'" in error for error in result.errors)

    @pytest.mark.asyncio
    async def test_uniswap_side_consistency_sell(self, validator, valid_uniswap_trade):
        """Test Uniswap side consistency for sell trades."""
        # amount1 positive (ETH in) should be sell
        valid_uniswap_trade["amount1"] = "1.0"
        valid_uniswap_trade["side"] = "buy"  # Wrong side
        result = await validator.validate_trade(valid_uniswap_trade, "uniswap_v3")

        assert not result.is_valid
        assert any("Side should be 'sell'" in error for error in result.errors)

    @pytest.mark.asyncio
    async def test_venue_mismatch(self, validator, valid_binance_trade):
        """Test validation fails for venue mismatch."""
        valid_binance_trade["venue"] = "uniswap_v3"
        result = await validator.validate_trade(valid_binance_trade, "binance")

        assert not result.is_valid
        assert any("Venue mismatch" in error for error in result.errors)

    @pytest.mark.asyncio
    async def test_event_id_format(self, validator, valid_binance_trade):
        """Test validation fails for wrong event_id format."""
        valid_binance_trade["event_id"] = "uniswap_12345"
        result = await validator.validate_trade(valid_binance_trade, "binance")

        assert not result.is_valid
        assert any("Event ID should start with venue" in error for error in result.errors)

    @pytest.mark.asyncio
    async def test_price_precision_warning(self, validator, valid_binance_trade):
        """Test warning for excessive price decimal places."""
        valid_binance_trade["price"] = "2345.6789012"  # More than 6 decimals
        result = await validator.validate_trade(valid_binance_trade, "binance")

        assert result.is_valid
        assert any("more than 6 decimal places" in warning for warning in result.warnings)

    @pytest.mark.asyncio
    async def test_volume_precision_error(self, validator, valid_binance_trade):
        """Test error for excessive volume decimal places."""
        valid_binance_trade["volume"] = "1.2345678901234567890123"  # More than 18 decimals
        result = await validator.validate_trade(valid_binance_trade, "binance")

        assert not result.is_valid
        assert any("more than 18 decimal places" in error for error in result.errors)


class TestDuplicateDetector:
    """Test cases for the DuplicateDetector class."""

    @pytest.fixture
    def detector(self):
        """Create a duplicate detector instance."""
        with patch.dict("os.environ", {
            "DUPLICATE_DETECTION_WINDOW_HOURS": "1",
            "DUPLICATE_DETECTION_MAX_CACHE_SIZE": "100000"
        }):
            return DuplicateDetector()

    @pytest.mark.asyncio
    async def test_no_duplicate_first_trade(self, detector, valid_binance_trade):
        """Test first trade is not marked as duplicate."""
        is_duplicate = await detector.is_duplicate(valid_binance_trade, "binance")
        assert not is_duplicate

    @pytest.mark.asyncio
    async def test_detect_duplicate(self, detector, valid_binance_trade):
        """Test duplicate detection for same trade."""
        # First occurrence
        is_duplicate1 = await detector.is_duplicate(valid_binance_trade, "binance")
        assert not is_duplicate1

        # Second occurrence (duplicate)
        is_duplicate2 = await detector.is_duplicate(valid_binance_trade, "binance")
        assert is_duplicate2

    @pytest.mark.asyncio
    async def test_different_trades_not_duplicate(self, detector, valid_binance_trade):
        """Test different trades are not marked as duplicate."""
        # First trade
        is_duplicate1 = await detector.is_duplicate(valid_binance_trade, "binance")
        assert not is_duplicate1

        # Different trade
        valid_binance_trade["trade_id"] = "999999"
        valid_binance_trade["price"] = "3000"
        is_duplicate2 = await detector.is_duplicate(valid_binance_trade, "binance")
        assert not is_duplicate2

    def test_stats_tracking(self, detector):
        """Test statistics tracking."""
        stats = detector.get_stats()
        assert stats["total_checked"] == 0
        assert stats["duplicates_found"] == 0
        assert stats["duplicate_rate"] == 0

    def test_hash_generation(self, detector, valid_binance_trade):
        """Test hash generation is consistent."""
        hash1 = detector._generate_hash(valid_binance_trade, "binance")
        hash2 = detector._generate_hash(valid_binance_trade, "binance")
        assert hash1 == hash2
        assert len(hash1) == 64  # SHA256 produces 64 hex characters

    def test_hash_generation_uniswap(self, detector, valid_uniswap_trade):
        """Test hash generation for Uniswap trades."""
        hash1 = detector._generate_hash(valid_uniswap_trade, "uniswap_v3")
        # Hash should include transaction hash and log index for Uniswap
        assert len(hash1) == 64

    @pytest.mark.asyncio
    async def test_cache_cleanup(self, detector, valid_binance_trade):
        """Test cache cleanup functionality."""
        await detector.is_duplicate(valid_binance_trade, "binance")
        assert len(detector.seen_hashes) == 1

        detector.clear_cache()
        assert len(detector.seen_hashes) == 0

    def test_collision_probability(self, detector):
        """Test collision probability calculation."""
        prob = detector.check_collision_probability()
        assert prob == 0.0  # Empty cache

        # Add some entries (mocking)
        detector.seen_hashes["hash1"] = datetime.now(timezone.utc)
        detector.seen_hashes["hash2"] = datetime.now(timezone.utc)
        prob = detector.check_collision_probability()
        assert prob > 0  # Non-zero but extremely small

    @pytest.mark.asyncio
    async def test_ttl_cache(self, detector, valid_binance_trade):
        """Test TTL cache functionality."""
        # Add a trade
        await detector.is_duplicate(valid_binance_trade, "binance")
        assert len(detector.seen_hashes) == 1

        # The TTLCache will automatically remove expired entries
        # This is handled by the cachetools library
        detector.cleanup_old_entries()
        assert detector.stats["cache_size"] == len(detector.seen_hashes)


class TestValidationRules:
    """Test cases for ValidationRules class."""

    @pytest.fixture
    def rules(self):
        """Create validation rules instance."""
        return ValidationRules(
            price_min=Decimal("100"),
            price_max=Decimal("10000"),
            price_max_deviation_percent=Decimal("50"),
            volume_min=Decimal("0.0001"),
            volume_max=Decimal("10000"),
        )

    def test_price_validation(self, rules):
        """Test price validation rules."""
        assert rules.is_price_valid(Decimal("500"))
        assert rules.is_price_valid(Decimal("100"))
        assert rules.is_price_valid(Decimal("10000"))
        assert not rules.is_price_valid(Decimal("50"))
        assert not rules.is_price_valid(Decimal("20000"))

    def test_volume_validation(self, rules):
        """Test volume validation rules."""
        assert rules.is_volume_valid(Decimal("1"))
        assert rules.is_volume_valid(Decimal("0.0001"))
        assert rules.is_volume_valid(Decimal("10000"))
        assert not rules.is_volume_valid(Decimal("0.00001"))
        assert not rules.is_volume_valid(Decimal("20000"))

    def test_deviation_check(self, rules):
        """Test price deviation check."""
        # 25% deviation - acceptable
        assert rules.is_deviation_acceptable(Decimal("2500"), Decimal("2000"))
        # 50% deviation - acceptable (at limit)
        assert rules.is_deviation_acceptable(Decimal("3000"), Decimal("2000"))
        # 100% deviation - not acceptable
        assert not rules.is_deviation_acceptable(Decimal("4000"), Decimal("2000"))
        # Zero last price - always acceptable
        assert rules.is_deviation_acceptable(Decimal("1000"), Decimal("0"))

    def test_get_rules_dict(self, rules):
        """Test getting rules as dictionary."""
        rules_dict = rules.get_rules()
        assert "price" in rules_dict
        assert "volume" in rules_dict
        assert rules_dict["price"]["min"] == 100.0
        assert rules_dict["price"]["max"] == 10000.0
        assert rules_dict["price"]["max_deviation_percent"] == 50.0
        assert rules_dict["volume"]["min"] == 0.0001
        assert rules_dict["volume"]["max"] == 10000.0