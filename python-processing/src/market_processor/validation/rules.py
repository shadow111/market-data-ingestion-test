"""Validation rules for market data."""

from decimal import Decimal
from typing import Dict, Any


class ValidationRules:
    """Configurable validation rules."""

    def __init__(
        self,
        price_min: Decimal,
        price_max: Decimal,
        price_max_deviation_percent: Decimal,
        volume_min: Decimal,
        volume_max: Decimal,
    ):
        """Initialize validation rules."""
        self.price_min = price_min
        self.price_max = price_max
        self.price_max_deviation_percent = price_max_deviation_percent
        self.volume_min = volume_min
        self.volume_max = volume_max

    def get_rules(self) -> Dict[str, Any]:
        """Get all validation rules as dictionary."""
        return {
            "price": {
                "min": float(self.price_min),
                "max": float(self.price_max),
                "max_deviation_percent": float(self.price_max_deviation_percent),
            },
            "volume": {
                "min": float(self.volume_min),
                "max": float(self.volume_max),
            },
        }

    def is_price_valid(self, price: Decimal) -> bool:
        """Check if price is within valid range."""
        return self.price_min <= price <= self.price_max

    def is_volume_valid(self, volume: Decimal) -> bool:
        """Check if volume is within valid range."""
        return self.volume_min <= volume <= self.volume_max

    def is_deviation_acceptable(
        self, current_price: Decimal, last_price: Decimal
    ) -> bool:
        """Check if price deviation is acceptable."""
        if last_price == 0:
            return True

        deviation = abs((current_price - last_price) / last_price * 100)
        return deviation <= self.price_max_deviation_percent