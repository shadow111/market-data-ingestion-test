#!/bin/bash

set -e

KAFKA_CONTAINER="kafka"
BOOTSTRAP_SERVER="localhost:9092"

echo "Creating Kafka topics..."

create_topic() {
    local TOPIC_NAME=$1
    local PARTITIONS=$2
    local REPLICATION_FACTOR=$3
    local CONFIG=$4

    echo "Creating topic: $TOPIC_NAME"

    docker exec $KAFKA_CONTAINER kafka-topics \
        --bootstrap-server $BOOTSTRAP_SERVER \
        --create \
        --if-not-exists \
        --topic $TOPIC_NAME \
        --partitions $PARTITIONS \
        --replication-factor $REPLICATION_FACTOR \
        --config retention.ms=604800000 \
        --config compression.type=snappy \
        --config cleanup.policy=delete \
        --config segment.ms=3600000 \
        $CONFIG

    if [ $? -eq 0 ]; then
        echo "Topic $TOPIC_NAME created"
    else
        echo "Failed to create topic $TOPIC_NAME"
    fi
}

# Raw trade topics - 3 partitions for parallelism
create_topic "raw.trades.binance" 3 1 "--config max.message.bytes=1048576"
create_topic "raw.trades.uniswap" 3 1 "--config max.message.bytes=1048576"

# Normalized trades topic
create_topic "normalized.trades" 3 1 "--config min.insync.replicas=1"

# Quality reports topic - 1 partition (low volume)
create_topic "quality.reports" 1 1 "--config retention.ms=2592000000"

echo ""
echo "Listing all topics:"
docker exec $KAFKA_CONTAINER kafka-topics \
    --bootstrap-server $BOOTSTRAP_SERVER \
    --list

echo ""
echo "Topic creation completed!"