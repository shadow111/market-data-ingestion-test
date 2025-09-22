"""Trade validation module."""

import os
from dataclasses import dataclass
from datetime import datetime, timezone, timedelta
from decimal import Decimal, InvalidOperation
from typing import List, Optional, Tuple

import structlog

from .rules import ValidationRules
from .deduplication import DuplicateDetector

logger = structlog.get_logger()


@dataclass
class ValidationResult:
    """Result of trade validation."""

    is_valid: bool
    is_duplicate: bool
    errors: List[str]
    warnings: List[str]


class Validator:
    """Trade validator with configurable rules."""

    def __init__(self):
        """Initialize validator with configuration from environment."""
        # Load validation thresholds
        self.price_min = Decimal(os.getenv("PRICE_MIN", "100.0"))
        self.price_max = Decimal(os.getenv("PRICE_MAX", "10000.0"))
        self.price_max_deviation_percent = Decimal(
            os.getenv("PRICE_MAX_DEVIATION_PERCENT", "50")
        )
        self.volume_min = Decimal(os.getenv("VOLUME_MIN", "0.0001"))
        self.volume_max = Decimal(os.getenv("VOLUME_MAX", "10000.0"))

        # Timestamp validation settings
        self.timestamp_clock_skew_seconds = int(os.getenv("TIMESTAMP_CLOCK_SKEW_SECONDS", "60"))
        self.timestamp_ms_threshold = float(os.getenv("TIMESTAMP_MS_THRESHOLD", "10000000000"))

        # Venue-specific settings
        self.uniswap_pool_address = os.getenv("UNISWAP_POOL_ADDRESS", "0x88e6a0c2ddd26feeb64f039a2c41296fcb3f5640")
        self.uniswap_min_block_number = int(os.getenv("UNISWAP_MIN_BLOCK_NUMBER", "17000000"))
        self.trading_symbol = os.getenv("TRADING_SYMBOL", "ETH/USDC")

        # Asset decimal places
        self.eth_decimal_places = int(os.getenv("ETH_DECIMAL_PLACES", "18"))
        self.usdc_decimal_places = int(os.getenv("USDC_DECIMAL_PLACES", "6"))

        # Initialize components
        self.rules = ValidationRules(
            price_min=self.price_min,
            price_max=self.price_max,
            price_max_deviation_percent=self.price_max_deviation_percent,
            volume_min=self.volume_min,
            volume_max=self.volume_max,
        )

        self.duplicate_detector = DuplicateDetector()

        # Price tracking for deviation checks
        self.last_prices = {"binance": None, "uniswap_v3": None}

    async def validate_trade(self, trade: dict, venue: str) -> ValidationResult:
        """Validate a trade record."""
        errors = []
        warnings = []

        # Check required fields
        required_fields = ["event_id", "timestamp", "price", "volume", "venue"]
        for field in required_fields:
            if field not in trade:
                errors.append(f"Missing required field: {field}")

        if errors:
            return ValidationResult(
                is_valid=False, is_duplicate=False, errors=errors, warnings=warnings
            )

        # Check for duplicates
        is_duplicate = await self.duplicate_detector.is_duplicate(trade, venue)

        # Validate timestamp
        timestamp_errors = self._validate_timestamp(trade.get("timestamp"))
        errors.extend(timestamp_errors)

        # Validate price
        price_errors, price_warnings = self._validate_price(
            trade.get("price"), venue
        )
        errors.extend(price_errors)
        warnings.extend(price_warnings)

        # Validate volume
        volume_errors = self._validate_volume(trade.get("volume"))
        errors.extend(volume_errors)

        # Validate venue-specific fields
        if venue == "binance":
            binance_errors = self._validate_binance_fields(trade)
            errors.extend(binance_errors)
        elif venue == "uniswap_v3":
            uniswap_errors = self._validate_uniswap_fields(trade)
            errors.extend(uniswap_errors)

        # Check data consistency
        consistency_errors = self._validate_consistency(trade, venue)
        errors.extend(consistency_errors)

        return ValidationResult(
            is_valid=len(errors) == 0,
            is_duplicate=is_duplicate,
            errors=errors,
            warnings=warnings,
        )

    def _validate_timestamp(self, timestamp) -> List[str]:
        """Validate trade timestamp."""
        errors = []

        if timestamp is None:
            errors.append("Timestamp is null")
            return errors

        try:
            # Parse timestamp
            if isinstance(timestamp, str):
                ts = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
            elif isinstance(timestamp, (int, float)):
                # Assume milliseconds if large number
                if timestamp > self.timestamp_ms_threshold:
                    ts = datetime.fromtimestamp(timestamp / 1000, tz=timezone.utc)
                else:
                    ts = datetime.fromtimestamp(timestamp, tz=timezone.utc)
            else:
                ts = timestamp

            # Only check if timestamp is not in future
            # Allow configurable clock skew for distributed systems
            now = datetime.now(timezone.utc)
            delay = (now - ts).total_seconds()

            if delay < -self.timestamp_clock_skew_seconds:
                errors.append(f"Timestamp in future: {-delay:.1f}s ahead of current time")

        except Exception as e:
            errors.append(f"Invalid timestamp format: {str(e)}")

        return errors

    def _validate_price(
        self, price, venue: str
    ) -> Tuple[List[str], List[str]]:
        """Validate trade price."""
        errors = []
        warnings = []

        if price is None:
            errors.append("Price is null")
            return errors, warnings

        try:
            price_decimal = Decimal(str(price))

            # Check bounds
            if price_decimal < self.price_min:
                errors.append(
                    f"Price too low: {price_decimal} < {self.price_min}"
                )
            elif price_decimal > self.price_max:
                errors.append(
                    f"Price too high: {price_decimal} > {self.price_max}"
                )

            # Check deviation from last price
            if self.last_prices[venue] is not None:
                deviation = abs(
                    (price_decimal - self.last_prices[venue])
                    / self.last_prices[venue]
                    * 100
                )
                if deviation > self.price_max_deviation_percent:
                    warnings.append(
                        f"Large price deviation: {deviation:.1f}% from last price"
                    )

            # Update last price
            self.last_prices[venue] = price_decimal

            # Check precision (USDC has configurable decimals)
            if len(str(price_decimal).split(".")[-1]) > self.usdc_decimal_places:
                warnings.append(f"Price has more than {self.usdc_decimal_places} decimal places")

        except (InvalidOperation, ValueError) as e:
            errors.append(f"Invalid price format: {str(e)}")

        return errors, warnings

    def _validate_volume(self, volume) -> List[str]:
        """Validate trade volume."""
        errors = []

        if volume is None:
            errors.append("Volume is null")
            return errors

        try:
            volume_decimal = Decimal(str(volume))

            # Check bounds
            if volume_decimal < self.volume_min:
                errors.append(
                    f"Volume too low: {volume_decimal} < {self.volume_min}"
                )
            elif volume_decimal > self.volume_max:
                errors.append(
                    f"Volume too high: {volume_decimal} > {self.volume_max}"
                )

            # Check if negative
            if volume_decimal < 0:
                errors.append("Volume cannot be negative")

            # Check precision (ETH has configurable decimals)
            if len(str(volume_decimal).split(".")[-1]) > self.eth_decimal_places:
                errors.append(f"Volume has more than {self.eth_decimal_places} decimal places")

        except (InvalidOperation, ValueError) as e:
            errors.append(f"Invalid volume format: {str(e)}")

        return errors

    def _validate_binance_fields(self, trade: dict) -> List[str]:
        """Validate Binance-specific fields."""
        errors = []

        # Check trade_id
        if "trade_id" not in trade:
            errors.append("Missing Binance trade_id")
        elif not isinstance(trade["trade_id"], (str, int)):
            errors.append("Invalid trade_id format")

        # Check side
        if "side" in trade and trade["side"] not in ["buy", "sell"]:
            errors.append(f"Invalid side: {trade['side']}")

        # Check symbol
        if "symbol" in trade:
            symbol = trade["symbol"].upper()
            expected_symbols = [self.trading_symbol.replace("/", ""), self.trading_symbol]
            if symbol not in expected_symbols:
                errors.append(f"Unexpected symbol: {symbol}")

        return errors

    def _validate_uniswap_fields(self, trade: dict) -> List[str]:
        """Validate Uniswap-specific fields."""
        errors = []

        # Check required Uniswap fields
        required_fields = [
            "block_number",
            "transaction_hash",
            "pool_address",
            "amount0",
            "amount1",
        ]

        for field in required_fields:
            if field not in trade:
                errors.append(f"Missing Uniswap field: {field}")

        # Check confirmation fields (if present, validate them)
        if "confirmations" in trade:
            try:
                confirmations = int(trade["confirmations"])
                if confirmations < 0:
                    errors.append(f"Invalid confirmations: {confirmations}")
            except (ValueError, TypeError):
                errors.append(f"Invalid confirmations format: {trade['confirmations']}")

        if "confirmation_status" in trade:
            valid_statuses = ["unconfirmed", "pending", "safe", "finalized"]
            if trade["confirmation_status"] not in valid_statuses:
                errors.append(f"Invalid confirmation status: {trade['confirmation_status']}")

        # Validate pool address
        if "pool_address" in trade:
            pool = trade["pool_address"].lower()
            if pool != self.uniswap_pool_address.lower():
                errors.append(f"Unexpected pool address: {pool}")

        # Validate transaction hash
        if "transaction_hash" in trade:
            tx_hash = trade["transaction_hash"]
            if not tx_hash.startswith("0x") or len(tx_hash) != 66:
                errors.append(f"Invalid transaction hash format: {tx_hash}")

        # Validate block number
        if "block_number" in trade:
            try:
                block_num = int(trade["block_number"])
                if block_num < self.uniswap_min_block_number:
                    errors.append(f"Block number too old: {block_num} < {self.uniswap_min_block_number}")
            except (ValueError, TypeError):
                errors.append(f"Invalid block number: {trade['block_number']}")

        return errors

    def _validate_consistency(self, trade: dict, venue: str) -> List[str]:
        """Validate data consistency."""
        errors = []

        # Check venue consistency
        if "venue" in trade and trade["venue"] != venue:
            errors.append(
                f"Venue mismatch: expected {venue}, got {trade['venue']}"
            )

        # Check event_id format
        if "event_id" in trade:
            event_id = trade["event_id"]
            if not event_id.startswith(venue):
                errors.append(
                    f"Event ID should start with venue: {event_id}"
                )

        # For Uniswap, only check side consistency
        # Volume conversion is handled by Rust, no need to re-validate
        if venue == "uniswap_v3" and all(
                k in trade for k in ["amount0", "amount1", "volume", "side"]
        ):
            # Check side consistency with amounts
            # Pool is ETH/USDC where token0=USDC, token1=ETH
            # When amount1 is negative (ETH out), user is buying ETH
            # When amount1 is positive (ETH in), user is selling ETH
            if trade["amount1"].startswith("-") and trade["side"] != "buy":
                errors.append("Side should be 'buy' when amount1 (ETH) is negative")
            elif not trade["amount1"].startswith("-") and trade["side"] != "sell":
                errors.append("Side should be 'sell' when amount1 (ETH) is positive")

        return errors