"""Unit tests for quality reporting module."""

import pytest
from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import Mock, patch
import numpy as np

from market_processor.quality import QualityReporter


@pytest.fixture
def reporter():
    """Create a quality reporter instance."""
    with patch.dict("os.environ", {
        "QUALITY_REPORT_WINDOW_MINUTES": "5",
        "QUALITY_MAX_PRICE_HISTORY": "1000",
        "QUALITY_MAX_ERROR_HISTORY": "100",
        "QUALITY_ERROR_MESSAGE_MAX_LENGTH": "200",
        "QUALITY_RECENT_ERRORS_LIMIT": "5",
        "QUALITY_WEIGHT_COMPLETENESS": "0.3",
        "QUALITY_WEIGHT_UNIQUENESS": "0.3",
        "QUALITY_WEIGHT_ACCURACY": "0.3",
        "QUALITY_WEIGHT_LATENCY": "0.1",
        "QUALITY_LATENCY_THRESHOLD_MS": "60000",
        "IQR_OUTLIER_MULTIPLIER": "1.5",
    }):
        return QualityReporter()


class TestQualityReporter:
    """Test cases for the QualityReporter class."""

    def test_record_valid_trade(self, reporter):
        """Test recording a valid trade."""
        reporter.record_valid_trade("binance", "2345.67", "1.234", 100, "finalized")

        metrics = reporter.metrics["binance"]
        assert metrics["total_records"] == 1
        assert metrics["valid_records"] == 1
        assert metrics["invalid_records"] == 0
        assert len(metrics["prices"]) == 1
        assert metrics["prices"][0] == 2345.67
        assert metrics["volumes"][0] == 1.234
        assert metrics["latencies"][0] == 100

    def test_record_valid_trade_with_confirmation(self, reporter):
        """Test recording a valid trade with confirmation status."""
        reporter.record_valid_trade("uniswap_v3", "2350.50", "0.5", 150, "pending")

        metrics = reporter.metrics["uniswap_v3"]
        assert metrics["total_records"] == 1
        assert metrics["valid_records"] == 1
        assert metrics["latencies"][0] == 150

    def test_record_invalid_trade(self, reporter):
        """Test recording an invalid trade."""
        errors = ["Price too high: 50000", "Volume too low: 0.00001"]
        reporter.record_invalid_trade("binance", errors)

        metrics = reporter.metrics["binance"]
        assert metrics["total_records"] == 1
        assert metrics["valid_records"] == 0
        assert metrics["invalid_records"] == 1
        assert "Price too high" in metrics["validation_errors"]
        assert metrics["validation_errors"]["Price too high"] == 1

    def test_record_duplicate(self, reporter):
        """Test recording a duplicate trade."""
        reporter.record_duplicate("uniswap_v3")

        metrics = reporter.metrics["uniswap_v3"]
        assert metrics["total_records"] == 1
        assert metrics["duplicate_records"] == 1
        assert metrics["valid_records"] == 0

    def test_quality_score_calculation(self, reporter):
        """Test quality score calculation."""
        # Record some trades
        for i in range(10):
            reporter.record_valid_trade("binance", "2345.67", "1.0", 100, "finalized")

        reporter.record_duplicate("binance")
        reporter.record_invalid_trade("binance", ["Test error"])

        metrics = reporter.metrics["binance"]
        score = reporter.calculate_quality_score(metrics)

        assert 0 <= score <= 1

        assert 0.85 < score < 0.95

    def test_quality_score_with_latency(self, reporter):
        """Test quality score calculation with latency component."""
        # Record trades with different latencies
        reporter.record_valid_trade("binance", "2000", "1.0", 1000, "finalized")  # 1 second
        reporter.record_valid_trade("binance", "2000", "1.0", 30000, "finalized")  # 30 seconds
        reporter.record_valid_trade("binance", "2000", "1.0", 60000, "finalized")  # 60 seconds

        metrics = reporter.metrics["binance"]
        score = reporter.calculate_quality_score(metrics)

        # Average latency is 30.33 seconds (30333ms)
        # With weight of 0.1 for latency, and threshold of 60000ms:
        # Latency component = (1 - 30333/60000) * 0.1 = 0.494 * 0.1 = 0.0494
        # Other components are perfect (0.3 + 0.3 + 0.3 = 0.9)
        # Total = 0.9 + 0.0494 = ~0.95
        assert 0 <= score <= 1
        # Score should still be high since latency weight is only 0.1
        assert 0.9 < score <= 1.0

    def test_quality_score_empty_metrics(self, reporter):
        """Test quality score with no data."""
        metrics = reporter._create_venue_metrics()
        score = reporter.calculate_quality_score(metrics)
        assert score == 0.0

    def test_price_statistics(self, reporter):
        """Test price statistics calculation."""
        prices = [2300.0, 2350.0, 2400.0, 2345.0, 2355.0]
        stats = reporter._calculate_price_statistics(prices)

        assert stats["min"] == 2300.0
        assert stats["max"] == 2400.0
        assert 2340 < stats["mean"] < 2360
        assert stats["median"] == 2350.0
        assert stats["std"] > 0
        assert "outliers" in stats

    def test_price_statistics_with_outliers(self, reporter):
        """Test price statistics with outlier detection."""
        # Create prices with an outlier
        prices = [2000, 2100, 2200, 2300, 2400, 5000]  # 5000 is an outlier
        stats = reporter._calculate_price_statistics(prices)

        assert stats["outliers"] >= 1  # Should detect at least the 5000 outlier

    def test_price_statistics_empty(self, reporter):
        """Test price statistics with no data."""
        stats = reporter._calculate_price_statistics([])

        assert stats["min"] == 0
        assert stats["max"] == 0
        assert stats["mean"] == 0
        assert stats["median"] == 0
        assert stats["std"] == 0
        assert stats["outliers"] == 0

    def test_volume_statistics(self, reporter):
        """Test volume statistics calculation."""
        volumes = [1.0, 2.0, 3.0, 4.0, 5.0]
        stats = reporter._calculate_volume_statistics(volumes)

        assert stats["total"] == 15.0
        assert stats["mean"] == 3.0
        assert stats["median"] == 3.0

    def test_volume_statistics_empty(self, reporter):
        """Test volume statistics with no data."""
        stats = reporter._calculate_volume_statistics([])

        assert stats["total"] == 0
        assert stats["mean"] == 0
        assert stats["median"] == 0

    def test_generate_reports(self, reporter):
        """Test report generation."""
        # Add some data
        for i in range(5):
            reporter.record_valid_trade("binance", f"{2300 + i * 10}", "1.0", 100, "finalized")

        reporter.record_duplicate("binance")
        reporter.record_invalid_trade("binance", ["Test error"])

        # Generate reports
        reports = reporter.generate_reports()

        assert len(reports) == 1
        report = reports[0]

        assert "report_id" in report
        assert report["venue"] == "binance"
        assert report["window_minutes"] == 5
        assert report["metrics"]["total_records"] == 7
        assert report["metrics"]["valid_records"] == 5
        assert report["metrics"]["duplicate_records"] == 1
        assert report["metrics"]["invalid_records"] == 1
        assert report["metrics"]["duplicate_rate"] == 1/7
        assert report["metrics"]["validation_error_rate"] == 1/7
        assert "price_statistics" in report
        assert "volume_statistics" in report
        assert "latency" in report
        assert report["latency"]["avg_ms"] == 100
        assert report["latency"]["max_ms"] == 100
        assert report["latency"]["min_ms"] == 100
        assert "quality_score" in report
        assert 0 <= report["quality_score"] <= 1
        assert "data_points_analyzed" in report
        assert report["data_points_analyzed"] == 5
        assert "report_sequence" in report
        assert report["report_sequence"] == 0

    def test_generate_reports_multiple_venues(self, reporter):
        """Test report generation for multiple venues."""
        reporter.record_valid_trade("binance", "2345.67", "1.0", 100, "finalized")
        reporter.record_valid_trade("uniswap_v3", "2350.50", "0.5", 150, "safe")

        reports = reporter.generate_reports()

        assert len(reports) == 2
        venues = [r["venue"] for r in reports]
        assert "binance" in venues
        assert "uniswap_v3" in venues

        # Check report IDs are unique
        report_ids = [r["report_id"] for r in reports]
        assert len(report_ids) == len(set(report_ids))

    def test_metrics_reset_after_report(self, reporter):
        """Test metrics are reset after generating report."""
        reporter.record_valid_trade("binance", "2345.67", "1.0", 100, "finalized")
        assert reporter.metrics["binance"]["total_records"] == 1

        reports = reporter.generate_reports()
        assert len(reports) == 1

        # Metrics should be reset
        assert reporter.metrics["binance"]["total_records"] == 0
        assert reporter.metrics["binance"]["valid_records"] == 0
        assert len(reporter.metrics["binance"]["prices"]) == 0
        assert len(reporter.metrics["binance"]["volumes"]) == 0

    def test_processing_error_tracking(self, reporter):
        """Test processing error tracking."""
        reporter.record_processing_error("binance", "Connection timeout")
        reporter.record_processing_error("binance", "Invalid JSON")

        assert len(reporter.metrics["binance"]["processing_errors"]) == 2
        assert reporter.metrics["binance"]["processing_errors"][0]["error"] == "Connection timeout"
        assert reporter.metrics["binance"]["processing_errors"][1]["error"] == "Invalid JSON"
        assert "timestamp" in reporter.metrics["binance"]["processing_errors"][0]

    def test_processing_error_truncation(self, reporter):
        """Test processing error message truncation."""
        long_error = "A" * 300  # Longer than max length
        reporter.record_processing_error("binance", long_error)

        stored_error = reporter.metrics["binance"]["processing_errors"][0]["error"]
        assert len(stored_error) == 200  # Should be truncated to max length

    def test_processing_error_limit(self, reporter):
        """Test processing errors are limited to max_error_history."""
        # Add 150 errors
        for i in range(150):
            reporter.record_processing_error("binance", f"Error {i}")

        # Should only keep last 100
        assert len(reporter.metrics["binance"]["processing_errors"]) == 100
        # Last error should be the most recent
        assert reporter.metrics["binance"]["processing_errors"][-1]["error"] == "Error 149"
        # First error should be Error 50 (since we kept last 100)
        assert reporter.metrics["binance"]["processing_errors"][0]["error"] == "Error 50"

    def test_recent_errors_in_report(self, reporter):
        """Test recent errors are included in report."""
        # Add more errors than the recent limit
        for i in range(10):
            reporter.record_processing_error("binance", f"Error {i}")

        reporter.record_valid_trade("binance", "2000", "1.0", 100, "finalized")
        reports = reporter.generate_reports()

        assert len(reports) == 1
        report = reports[0]
        assert "recent_errors" in report
        assert len(report["recent_errors"]) == 5  # Only recent 5
        # Should be the last 5 errors
        assert report["recent_errors"][-1]["error"] == "Error 9"

    def test_price_history_tracking(self, reporter):
        """Test price history tracking for outlier detection."""
        # Add many prices
        for i in range(1500):
            reporter.record_valid_trade("binance", f"{2000 + i}", "1.0", 100, "finalized")

        # Price history should be limited to max_price_history
        assert len(reporter.price_history["binance"]) == 1000

    def test_get_current_stats(self, reporter):
        """Test getting current statistics without reset."""
        reporter.record_valid_trade("binance", "2345.67", "1.0", 100, "finalized")
        reporter.record_valid_trade("uniswap_v3", "2350.50", "0.5", 150, "pending")

        stats = reporter.get_current_stats()

        assert "binance" in stats
        assert "uniswap_v3" in stats
        assert stats["binance"]["total_records"] == 1
        assert stats["binance"]["valid_records"] == 1
        assert "quality_score" in stats["binance"]
        assert "last_update" in stats["binance"]

        # Verify metrics weren't reset
        assert reporter.metrics["binance"]["total_records"] == 1
        assert reporter.metrics["uniswap_v3"]["total_records"] == 1

    def test_report_counter_increment(self, reporter):
        """Test report counter increments across generations."""
        reporter.record_valid_trade("binance", "2000", "1.0", 100, "finalized")

        reports1 = reporter.generate_reports()
        assert reports1[0]["report_sequence"] == 0

        reporter.record_valid_trade("binance", "2000", "1.0", 100, "finalized")
        reports2 = reporter.generate_reports()
        assert reports2[0]["report_sequence"] == 1

    def test_validation_error_categorization(self, reporter):
        """Test validation errors are properly categorized."""
        errors = [
            "Price too high: 50000",
            "Volume too low: 0.00001",
            "Price too high: 60000",
            "Invalid timestamp format: bad_time"
        ]

        for error in errors:
            reporter.record_invalid_trade("binance", [error])

        metrics = reporter.metrics["binance"]
        assert metrics["validation_errors"]["Price too high"] == 2
        assert metrics["validation_errors"]["Volume too low"] == 1
        assert metrics["validation_errors"]["Invalid timestamp format"] == 1

    def test_venue_not_in_metrics(self, reporter):
        """Test handling of unknown venue."""
        # Try to record for unknown venue
        reporter.record_valid_trade("unknown_venue", "2000", "1.0", 100, "finalized")

        # Should not crash, just ignore
        assert "unknown_venue" not in reporter.metrics

    def test_weighted_quality_calculation(self, reporter):
        """Test quality score uses configured weights."""
        # Create perfect metrics
        metrics = {
            "total_records": 100,
            "valid_records": 100,
            "duplicate_records": 0,
            "invalid_records": 0,
            "latencies": [1000],  # 1 second average
        }

        score = reporter.calculate_quality_score(metrics)

        # With perfect completeness, uniqueness, and accuracy
        # completeness: 1.0 * 0.3 = 0.3
        # uniqueness: 1.0 * 0.3 = 0.3
        # accuracy: 1.0 * 0.3 = 0.3
        # latency: (1 - 1000/60000) * 0.1 = 0.983 * 0.1 = 0.0983
        # Total: ~0.998
        assert 0.99 <= score <= 1.0