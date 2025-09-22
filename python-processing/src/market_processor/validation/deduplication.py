"""Duplicate detection module using SHA256 hashing."""

import hashlib
import os
from datetime import datetime, timedelta, timezone
from typing import Dict, Optional

from cachetools import TTLCache
import structlog

logger = structlog.get_logger()


class DuplicateDetector:
    """Detects duplicate trades using SHA256 hashing with LRU cache."""

    def __init__(self):
        """Initialize duplicate detector."""
        # Cache configuration
        window_hours = int(os.getenv("DUPLICATE_DETECTION_WINDOW_HOURS", "1"))
        cache_ttl_seconds = window_hours * 3600
        max_cache_size = int(os.getenv("DUPLICATE_DETECTION_MAX_CACHE_SIZE", "100000"))

        # TTL cache for recent trade hashes
        self.seen_hashes = TTLCache(maxsize=max_cache_size, ttl=cache_ttl_seconds)

        # Statistics
        self.stats = {
            "total_checked": 0,
            "duplicates_found": 0,
            "cache_size": 0,
        }

        logger.info(
            "Duplicate detector initialized",
            window_hours=window_hours,
            max_cache_size=max_cache_size,
        )

    def _generate_hash(self, trade: dict, venue: str) -> str:
        """Generate SHA256 hash for trade deduplication."""
        # Create unique identifier from critical fields
        # Using venue, trade_id, and timestamp for uniqueness
        unique_fields = []

        # Venue
        unique_fields.append(venue)

        # Trade ID (different field names for different venues)
        if venue == "binance":
            unique_fields.append(str(trade.get("trade_id", "")))
        elif venue == "uniswap_v3":
            # For Uniswap, use transaction hash and log index
            unique_fields.append(str(trade.get("transaction_hash", "")))
            unique_fields.append(str(trade.get("log_index", "")))
        else:
            # Fallback to event_id
            unique_fields.append(str(trade.get("event_id", "")))

        # Timestamp
        timestamp = trade.get("timestamp")
        if isinstance(timestamp, datetime):
            unique_fields.append(timestamp.isoformat())
        else:
            unique_fields.append(str(timestamp))

        # Additional fields for extra safety
        unique_fields.append(str(trade.get("price", "")))
        unique_fields.append(str(trade.get("volume", "")))

        # Create hash
        hash_input = "|".join(unique_fields)
        return hashlib.sha256(hash_input.encode()).hexdigest()

    async def is_duplicate(self, trade: dict, venue: str) -> bool:
        """Check if trade is a duplicate."""
        self.stats["total_checked"] += 1

        # Generate hash
        trade_hash = self._generate_hash(trade, venue)

        # Check if we've seen this hash before
        if trade_hash in self.seen_hashes:
            self.stats["duplicates_found"] += 1
            logger.debug(
                "Duplicate detected",
                venue=venue,
                event_id=trade.get("event_id"),
                hash=trade_hash[:8],  # Log first 8 chars of hash
            )
            return True

        # Add to cache with current timestamp
        self.seen_hashes[trade_hash] = datetime.now(timezone.utc)
        self.stats["cache_size"] = len(self.seen_hashes)

        return False

    def get_stats(self) -> Dict:
        """Get deduplication statistics."""
        self.stats["cache_size"] = len(self.seen_hashes)
        self.stats["duplicate_rate"] = (
            self.stats["duplicates_found"] / max(self.stats["total_checked"], 1) * 100
        )
        return self.stats.copy()

    def clear_cache(self):
        """Clear the duplicate detection cache."""
        self.seen_hashes.clear()
        self.stats["cache_size"] = 0
        logger.info("Duplicate detection cache cleared")

    def check_collision_probability(self) -> float:
        """Calculate approximate probability of hash collision."""
        # Using birthday paradox approximation
        # P(collision) ≈ 1 - e^(-n^2 / 2m)
        # where n = number of items, m = 2^256 (for SHA256)
        n = len(self.seen_hashes)
        if n < 2:
            return 0.0

        # For SHA256, collision probability is negligible until n > 10^38
        # We'll return a very small number for practical purposes
        return n * (n - 1) / (2 * (2**256))

    def cleanup_old_entries(self):
        """Manually cleanup old entries if needed."""
        # TTLCache handles this automatically, but we can force it
        # by accessing the cache, which triggers cleanup
        _ = len(self.seen_hashes)
        self.stats["cache_size"] = len(self.seen_hashes)