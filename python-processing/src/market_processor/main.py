"""Main entry point for market data processing pipeline."""

import asyncio
import json
import os
import signal
import sys
from typing import Optional
import logging

from dotenv import load_dotenv
from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError
import structlog

from market_processor.validation import Validator, ValidationResult
from market_processor.normalization import Normalizer
from market_processor.quality import QualityReporter
from market_processor.storage import StorageManager

# Load environment variables from .env file BEFORE any os.getenv() calls
load_dotenv()

log_level = os.getenv("LOG_LEVEL", "INFO").upper()

logging.basicConfig(
    level=getattr(logging, log_level),
)
# Configure structured logging
structlog.configure(
    processors=[
        structlog.stdlib.filter_by_level,
        structlog.stdlib.add_logger_name,
        structlog.stdlib.add_log_level,
        structlog.stdlib.PositionalArgumentsFormatter(),
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
        structlog.processors.UnicodeDecoder(),
        structlog.dev.ConsoleRenderer()
    ],
    context_class=dict,
    logger_factory=structlog.stdlib.LoggerFactory(),
    cache_logger_on_first_use=True,
)

logger = structlog.get_logger()


class MarketDataProcessor:
    """Main processor for market data pipeline."""

    def __init__(self):
        """Initialize the processor with configuration from environment."""
        # Environment variables already loaded at module level
        self.bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        self.consumer_group_id = os.getenv("CONSUMER_GROUP_ID", "market-processor")
        self.batch_size = int(os.getenv("VALIDATION_BATCH_SIZE", "100"))

        # Kafka topic names
        self.topic_binance_raw = os.getenv("KAFKA_TOPIC_BINANCE_RAW", "raw.trades.binance")
        self.topic_uniswap_raw = os.getenv("KAFKA_TOPIC_UNISWAP_RAW", "raw.trades.uniswap")
        self.topic_normalized = os.getenv("KAFKA_TOPIC_NORMALIZED", "normalized.trades")
        self.topic_quality = os.getenv("KAFKA_TOPIC_QUALITY", "quality.reports")

        # Kafka consumer settings
        self.auto_offset_reset = os.getenv("KAFKA_AUTO_OFFSET_RESET", "latest")
        self.enable_auto_commit = os.getenv("KAFKA_ENABLE_AUTO_COMMIT", "true").lower() == "true"
        self.session_timeout_ms = int(os.getenv("KAFKA_SESSION_TIMEOUT_MS", "30000"))
        self.heartbeat_interval_ms = int(os.getenv("KAFKA_HEARTBEAT_INTERVAL_MS", "10000"))

        # Kafka producer settings
        # acks can be 0, 1, or 'all' - handle both int and string
        acks_value = os.getenv("KAFKA_PRODUCER_ACKS", "1")
        self.producer_acks = acks_value if acks_value == "all" else int(acks_value)
        self.producer_retries = int(os.getenv("KAFKA_PRODUCER_RETRIES", "3"))
        self.producer_batch_size = int(os.getenv("KAFKA_PRODUCER_BATCH_SIZE", "16384"))
        self.producer_linger_ms = int(os.getenv("KAFKA_PRODUCER_LINGER_MS", "10"))

        # Initialize components
        self.validator = Validator()
        self.normalizer = Normalizer()
        self.quality_reporter = QualityReporter()
        self.storage_manager = StorageManager()

        # Initialize Kafka consumer
        self.consumer = None
        self.producer = None
        self.running = False

    def initialize_kafka(self):
        """Initialize Kafka consumer and producer."""
        try:
            # Consumer for raw trades
            self.consumer = KafkaConsumer(
                self.topic_binance_raw,
                self.topic_uniswap_raw,
                bootstrap_servers=self.bootstrap_servers,
                group_id=self.consumer_group_id,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                auto_offset_reset=self.auto_offset_reset,
                enable_auto_commit=self.enable_auto_commit,
                max_poll_records=self.batch_size,
                session_timeout_ms=self.session_timeout_ms,
                heartbeat_interval_ms=self.heartbeat_interval_ms,
            )

            # Producer for normalized trades and quality reports
            self.producer = KafkaProducer(
                bootstrap_servers=self.bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
                #compression_type="snappy",
                acks=self.producer_acks,
                retries=self.producer_retries,
                batch_size=self.producer_batch_size,
                linger_ms=self.producer_linger_ms,
            )

            logger.info(
                "Kafka initialized",
                bootstrap_servers=self.bootstrap_servers,
                consumer_group=self.consumer_group_id
            )

        except KafkaError as e:
            logger.error("Failed to initialize Kafka", error=str(e))
            raise

    async def process_message(self, message) -> Optional[dict]:
        """Process a single message through validation and normalization."""
        try:
            venue = "binance" if "binance" in message.topic else "uniswap_v3"
            raw_trade = message.value

            # Add metadata
            raw_trade["_topic"] = message.topic
            raw_trade["_partition"] = message.partition
            raw_trade["_offset"] = message.offset
            raw_trade["_timestamp"] = message.timestamp

            # Validate
            validation_result = await self.validator.validate_trade(raw_trade, venue)

            if not validation_result.is_valid:
                logger.warning(
                    "Trade validation failed",
                    venue=venue,
                    event_id=raw_trade.get("event_id"),
                    errors=validation_result.errors
                )
                # Update quality metrics
                self.quality_reporter.record_invalid_trade(venue, validation_result.errors)
                return None

            # Check for duplicates
            if validation_result.is_duplicate:
                logger.debug(
                    "Duplicate trade detected",
                    venue=venue,
                    event_id=raw_trade.get("event_id")
                )
                self.quality_reporter.record_duplicate(venue)
                return None

            # Normalize
            normalized_trade = await self.normalizer.normalize(raw_trade, venue)

            # Update quality metrics
            self.quality_reporter.record_valid_trade(
                venue,
                normalized_trade["price"],
                normalized_trade["volume"],
                normalized_trade["latency_ms"],
                normalized_trade.get("confirmation_status", "unknown")
            )

            return normalized_trade

        except Exception as e:
            logger.error(
                "Error processing message",
                error=str(e),
                topic=message.topic,
                offset=message.offset
            )
            self.quality_reporter.record_processing_error(venue, str(e))
            return None

    async def publish_normalized_trade(self, trade: dict):
        """Publish normalized trade to Kafka."""
        try:
            self.producer.send(
                self.topic_normalized,
                key=trade["event_id"],
                value=trade
            )
        except Exception as e:
            logger.error("Failed to publish normalized trade", error=str(e))

    async def publish_quality_report(self):
        """Generate and publish quality report."""
        try:
            reports = self.quality_reporter.generate_reports()

            for report in reports:
                self.producer.send(
                    self.topic_quality,
                    key=report["venue"],
                    value=report
                )

                # Also store in database
                await self.storage_manager.store_quality_report(report)

            logger.info(
                "Quality reports published",
                count=len(reports)
            )

        except Exception as e:
            logger.error("Failed to publish quality reports", error=str(e))

    async def process_batch(self):
        """Process a batch of messages."""
        messages = self.consumer.poll(timeout_ms=1000, max_records=self.batch_size)

        if not messages:
            return

        normalized_trades = []

        for topic_partition, records in messages.items():
            for record in records:
                normalized = await self.process_message(record)
                if normalized:
                    normalized_trades.append(normalized)

        # Publish normalized trades
        for trade in normalized_trades:
            await self.publish_normalized_trade(trade)

        # Store in database
        if normalized_trades:
            await self.storage_manager.store_trades(normalized_trades)

        # Flush producer
        self.producer.flush(timeout=1)

        logger.info(
            "Batch processed",
            total_messages=sum(len(records) for records in messages.values()),
            normalized_count=len(normalized_trades)
        )

    async def run(self):
        """Main processing loop."""
        self.running = True
        logger.info("Market data processor started")

        # Initialize connections
        self.initialize_kafka()
        await self.storage_manager.initialize()

        # Quality report interval (5 minutes)
        quality_report_interval = int(os.getenv("QUALITY_REPORT_INTERVAL_SECONDS", "300"))
        last_quality_report = asyncio.get_event_loop().time()

        try:
            while self.running:
                # Process batch
                await self.process_batch()

                # Check if we need to generate quality report
                current_time = asyncio.get_event_loop().time()
                if current_time - last_quality_report >= quality_report_interval:
                    await self.publish_quality_report()
                    last_quality_report = current_time

                # Small delay to prevent tight loop
                await asyncio.sleep(0.1)

        except KeyboardInterrupt:
            logger.info("Received shutdown signal")
        except Exception as e:
            logger.error("Fatal error in processing loop", error=str(e))
            raise
        finally:
            await self.shutdown()

    async def shutdown(self):
        """Graceful shutdown."""
        logger.info("Shutting down processor...")
        self.running = False

        # Final quality report
        await self.publish_quality_report()

        # Close connections
        if self.consumer:
            self.consumer.close()
        if self.producer:
            self.producer.close()
        await self.storage_manager.close()

        logger.info("Shutdown complete")


def main():
    """Main entry point."""
    processor = MarketDataProcessor()

    # Setup signal handlers
    def signal_handler(sig, frame):
        logger.info(f"Received signal {sig}")
        processor.running = False

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    # Run the processor
    try:
        asyncio.run(processor.run())
    except Exception as e:
        logger.error("Fatal error", error=str(e))
        sys.exit(1)


if __name__ == "__main__":
    main()