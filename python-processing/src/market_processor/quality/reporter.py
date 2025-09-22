"""Quality reporting module for data quality metrics."""

import os
from collections import defaultdict
from datetime import datetime, timezone, timedelta
from decimal import Decimal
from typing import Dict, List, Optional

import structlog
import numpy as np

logger = structlog.get_logger()


class QualityReporter:
    """Generates quality reports for market data processing."""

    def __init__(self):
        """Initialize quality reporter."""
        self.window_minutes = int(os.getenv("QUALITY_REPORT_WINDOW_MINUTES", "5"))

        # Metrics storage per venue
        self.metrics = {
            "binance": self._create_venue_metrics(),
            "uniswap_v3": self._create_venue_metrics(),
        }

        # Price tracking for outlier detection
        self.price_history = {
            "binance": [],
            "uniswap_v3": [],
        }
        self.max_price_history = int(os.getenv("QUALITY_MAX_PRICE_HISTORY", "1000"))
        self.max_error_history = int(os.getenv("QUALITY_MAX_ERROR_HISTORY", "100"))
        self.error_message_max_length = int(os.getenv("QUALITY_ERROR_MESSAGE_MAX_LENGTH", "200"))
        self.recent_errors_limit = int(os.getenv("QUALITY_RECENT_ERRORS_LIMIT", "5"))

        # Quality score configuration
        self.weight_completeness = float(os.getenv("QUALITY_WEIGHT_COMPLETENESS", "0.3"))
        self.weight_uniqueness = float(os.getenv("QUALITY_WEIGHT_UNIQUENESS", "0.3"))
        self.weight_accuracy = float(os.getenv("QUALITY_WEIGHT_ACCURACY", "0.3"))
        self.weight_latency = float(os.getenv("QUALITY_WEIGHT_LATENCY", "0.1"))
        self.latency_threshold_ms = int(os.getenv("QUALITY_LATENCY_THRESHOLD_MS", "60000"))

        # Statistical analysis
        self.iqr_outlier_multiplier = float(os.getenv("IQR_OUTLIER_MULTIPLIER", "1.5"))

        self.report_counter = 0

    def _create_venue_metrics(self) -> dict:
        """Create empty metrics structure for a venue."""
        return {
            "total_records": 0,
            "valid_records": 0,
            "duplicate_records": 0,
            "invalid_records": 0,
            "validation_errors": defaultdict(int),
            "processing_errors": [],
            "prices": [],
            "volumes": [],
            "latencies": [],
            "last_update": datetime.now(timezone.utc),
        }

    def record_valid_trade(
        self, venue: str, price: str, volume: str, latency_ms: int,
        confirmation_status: str = "unknown"
    ):
        """Record a valid trade for quality metrics."""
        if venue not in self.metrics:
            return

        metrics = self.metrics[venue]
        metrics["total_records"] += 1
        metrics["valid_records"] += 1

        # Store price and volume for statistics
        try:
            price_decimal = Decimal(price)
            volume_decimal = Decimal(volume)

            metrics["prices"].append(float(price_decimal))
            metrics["volumes"].append(float(volume_decimal))
            metrics["latencies"].append(latency_ms)

            # Update price history for outlier detection
            self.price_history[venue].append(float(price_decimal))
            if len(self.price_history[venue]) > self.max_price_history:
                self.price_history[venue].pop(0)

        except Exception as e:
            logger.warning(f"Error recording trade metrics: {e}")

        metrics["last_update"] = datetime.now(timezone.utc)

    def record_invalid_trade(self, venue: str, errors: List[str]):
        """Record an invalid trade."""
        if venue not in self.metrics:
            return

        metrics = self.metrics[venue]
        metrics["total_records"] += 1
        metrics["invalid_records"] += 1

        # Count error types
        for error in errors:
            # Extract error type from message
            error_type = error.split(":")[0] if ":" in error else error
            metrics["validation_errors"][error_type] += 1

        metrics["last_update"] = datetime.now(timezone.utc)

    def record_duplicate(self, venue: str):
        """Record a duplicate trade."""
        if venue not in self.metrics:
            return

        metrics = self.metrics[venue]
        metrics["total_records"] += 1
        metrics["duplicate_records"] += 1
        metrics["last_update"] = datetime.now(timezone.utc)

    def record_processing_error(self, venue: str, error: str):
        """Record a processing error."""
        if venue not in self.metrics:
            return

        metrics = self.metrics[venue]
        metrics["processing_errors"].append(
            {
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "error": error[:self.error_message_max_length],
            }
        )

        # Keep only last N errors
        if len(metrics["processing_errors"]) > self.max_error_history:
            metrics["processing_errors"] = metrics["processing_errors"][-self.max_error_history:]

    def calculate_quality_score(self, metrics: dict) -> float:
        """Calculate quality score based on metrics."""
        if metrics["total_records"] == 0:
            return 0.0

        # Component scores
        completeness = metrics["valid_records"] / max(metrics["total_records"], 1)
        uniqueness = 1 - (metrics["duplicate_records"] / max(metrics["total_records"], 1))

        # Latency score (normalized, lower is better)
        if metrics["latencies"]:
            avg_latency = np.mean(metrics["latencies"])
            # Normalize to 0-1 using configurable threshold
            latency_score = max(0, 1 - (avg_latency / self.latency_threshold_ms))
        else:
            latency_score = 0

        # Error rate score
        error_rate = metrics["invalid_records"] / max(metrics["total_records"], 1)
        accuracy = 1 - error_rate

        # Weighted average with configurable weights
        quality_score = (
            completeness * self.weight_completeness
            + uniqueness * self.weight_uniqueness
            + accuracy * self.weight_accuracy
            + latency_score * self.weight_latency
        )

        return round(quality_score, 2)

    def _calculate_price_statistics(self, prices: List[float]) -> dict:
        """Calculate price statistics."""
        if not prices:
            return {
                "min": 0,
                "max": 0,
                "mean": 0,
                "median": 0,
                "std": 0,
                "outliers": 0,
            }

        prices_array = np.array(prices)

        # Calculate outliers using IQR method with configurable multiplier
        q1, q3 = np.percentile(prices_array, [25, 75])
        iqr = q3 - q1
        lower_bound = q1 - self.iqr_outlier_multiplier * iqr
        upper_bound = q3 + self.iqr_outlier_multiplier * iqr
        outliers = np.sum((prices_array < lower_bound) | (prices_array > upper_bound))

        return {
            "min": float(np.min(prices_array)),
            "max": float(np.max(prices_array)),
            "mean": float(np.mean(prices_array)),
            "median": float(np.median(prices_array)),
            "std": float(np.std(prices_array)),
            "outliers": int(outliers),
        }

    def _calculate_volume_statistics(self, volumes: List[float]) -> dict:
        """Calculate volume statistics."""
        if not volumes:
            return {"total": 0, "mean": 0, "median": 0}

        volumes_array = np.array(volumes)

        return {
            "total": float(np.sum(volumes_array)),
            "mean": float(np.mean(volumes_array)),
            "median": float(np.median(volumes_array)),
        }

    def generate_reports(self) -> List[dict]:
        """Generate quality reports for all venues."""
        reports = []
        current_time = datetime.now(timezone.utc)

        for venue, metrics in self.metrics.items():
            if metrics["total_records"] == 0:
                continue

            # Calculate statistics
            price_stats = self._calculate_price_statistics(metrics["prices"])
            volume_stats = self._calculate_volume_statistics(metrics["volumes"])

            # Calculate average latency
            avg_latency = (
                np.mean(metrics["latencies"]) if metrics["latencies"] else 0
            )

            # Create report
            report = {
                "report_id": f"{venue}_{current_time.timestamp():.0f}_{self.report_counter}",
                "timestamp": current_time.isoformat(),
                "venue": venue,
                "window_minutes": self.window_minutes,
                "metrics": {
                    "total_records": metrics["total_records"],
                    "valid_records": metrics["valid_records"],
                    "invalid_records": metrics["invalid_records"],
                    "duplicate_records": metrics["duplicate_records"],
                    "duplicate_rate": metrics["duplicate_records"]
                    / max(metrics["total_records"], 1),
                    "validation_error_rate": metrics["invalid_records"]
                    / max(metrics["total_records"], 1),
                },
                "price_statistics": price_stats,
                "volume_statistics": volume_stats,
                "latency": {
                    "avg_ms": avg_latency,
                    "max_ms": max(metrics["latencies"]) if metrics["latencies"] else 0,
                    "min_ms": min(metrics["latencies"]) if metrics["latencies"] else 0,
                },
                "validation_errors": dict(metrics["validation_errors"]),
                "quality_score": self.calculate_quality_score(metrics),
                "data_points_analyzed": len(metrics["prices"]),
                "report_sequence": self.report_counter,
            }

            # Add recent processing errors if any
            if metrics["processing_errors"]:
                report["recent_errors"] = metrics["processing_errors"][-self.recent_errors_limit:]

            reports.append(report)

            # Log summary
            logger.info(
                "Quality report generated",
                venue=venue,
                quality_score=report["quality_score"],
                total_records=metrics["total_records"],
                duplicate_rate=f"{report['metrics']['duplicate_rate']:.2%}",
            )

            # Reset metrics for next window
            self.metrics[venue] = self._create_venue_metrics()

        self.report_counter += 1
        return reports

    def get_current_stats(self) -> dict:
        """Get current statistics without resetting."""
        stats = {}

        for venue, metrics in self.metrics.items():
            if metrics["total_records"] > 0:
                stats[venue] = {
                    "total_records": metrics["total_records"],
                    "valid_records": metrics["valid_records"],
                    "quality_score": self.calculate_quality_score(metrics),
                    "last_update": metrics["last_update"].isoformat(),
                }

        return stats