#!/bin/bash

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Configuration from environment with defaults
SCHEMA_REGISTRY_URL="${SCHEMA_REGISTRY_URL:-http://localhost:8081}"
CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
MINIO_URL="${MINIO_URL:-http://minio:9000}"
MINIO_USER="${MINIO_USER:-admin}"
MINIO_PASSWORD="${MINIO_PASSWORD:-minio_pass_123}"
MINIO_BUCKET="${MINIO_BUCKET:-market-data}"

# Connector configuration values
S3_PART_SIZE="${S3_PART_SIZE:-5242880}"
FLUSH_SIZE="${FLUSH_SIZE:-1000}"
FLUSH_SIZE_NORMALIZED="${FLUSH_SIZE_NORMALIZED:-5000}"
ROTATE_INTERVAL_MS="${ROTATE_INTERVAL_MS:-300000}"
ROTATE_SCHEDULE_MS="${ROTATE_SCHEDULE_MS:-60000}"
PARTITION_DURATION_MS="${PARTITION_DURATION_MS:-3600000}"
ERROR_TOLERANCE="${ERROR_TOLERANCE:-none}"
AUTO_OFFSET_RESET="${AUTO_OFFSET_RESET:-earliest}"
CONNECT_TASKS_MAX="${CONNECT_TASKS_MAX:-2}"
AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-admin}"
AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-minio_pass_123}"

echo -e "${YELLOW}Starting Kafka Connect deployment...${NC}"

# Wait for services to be ready
echo -e "${YELLOW}Waiting for services to be ready...${NC}"

# Wait for Schema Registry
until curl -s -f "${SCHEMA_REGISTRY_URL}/subjects" > /dev/null 2>&1; do
    echo "Waiting for Schema Registry..."
    sleep 5
done
echo -e "${GREEN}Schema Registry is ready${NC}"

# Wait for Kafka Connect
until curl -s -f "${CONNECT_URL}/connectors" > /dev/null 2>&1; do
    echo "Waiting for Kafka Connect..."
    sleep 5
done
echo -e "${GREEN}Kafka Connect is ready${NC}"

# Deploy Kafka Connect connectors
echo -e "${YELLOW}Deploying Kafka Connect connectors...${NC}"

# Function to deploy connector with environment substitution
deploy_connector() {
    local template_file=$1
    local connector_name=$(basename $template_file .json)

    echo "Deploying ${connector_name}..."

    # Read the template and substitute environment variables
    config=$(cat "$template_file")

    # Replace all environment variable placeholders
    config="${config//\$\{env:MINIO_BUCKET:-market-data\}/$MINIO_BUCKET}"
    config="${config//\$\{env:MINIO_URL:-http:\/\/minio:9000\}/$MINIO_URL}"
    config="${config//\$\{env:S3_PART_SIZE:-5242880\}/$S3_PART_SIZE}"
    config="${config//\$\{env:FLUSH_SIZE:-1000\}/$FLUSH_SIZE}"
    config="${config//\$\{env:FLUSH_SIZE_NORMALIZED:-5000\}/$FLUSH_SIZE_NORMALIZED}"
    config="${config//\$\{env:ROTATE_INTERVAL_MS:-300000\}/$ROTATE_INTERVAL_MS}"
    config="${config//\$\{env:ROTATE_SCHEDULE_MS:-60000\}/$ROTATE_SCHEDULE_MS}"
    config="${config//\$\{env:PARTITION_DURATION_MS:-3600000\}/$PARTITION_DURATION_MS}"
    config="${config//\$\{env:AUTO_OFFSET_RESET:-earliest\}/$AUTO_OFFSET_RESET}"
    config="${config//\$\{env:CONNECT_TASKS_MAX:-2\}/$CONNECT_TASKS_MAX}"
    config="${config//\$\{env:SCHEMA_REGISTRY_URL:-http:\/\/schema-registry:8081\}/$SCHEMA_REGISTRY_URL}"
    config="${config//\$\{env:AWS_ACCESS_KEY_ID\}/$AWS_ACCESS_KEY_ID}"
    config="${config//\$\{env:AWS_SECRET_ACCESS_KEY\}/$AWS_SECRET_ACCESS_KEY}"

    # Check if connector already exists
    if curl -s -f "${CONNECT_URL}/connectors/${connector_name}" > /dev/null 2>&1; then
        echo "Updating existing connector ${connector_name}..."
        # Extract just the config portion
        config_only=$(echo "$config" | sed -n '/"config":/,/^}/p' | sed '1s/.*{/{/; $s/}.*/}/')
        response=$(curl -s -X PUT "${CONNECT_URL}/connectors/${connector_name}/config" \
            -H "Content-Type: application/json" \
            -d "$config_only")
    else
        echo "Creating new connector ${connector_name}..."
        response=$(curl -s -X POST "${CONNECT_URL}/connectors" \
            -H "Content-Type: application/json" \
            -d "$config")
    fi

    # Check response
    if echo "$response" | grep -q "error_code"; then
        echo -e "${RED}Failed to deploy ${connector_name}:${NC}"
        echo "$response" | head -20
    else
        echo -e "${GREEN}Successfully deployed ${connector_name}${NC}"

        # Check connector status
        sleep 3
        status_response=$(curl -s "${CONNECT_URL}/connectors/${connector_name}/status")
        if echo "$status_response" | grep -q "RUNNING"; then
            echo -e "${GREEN}  Connector ${connector_name} is RUNNING${NC}"
        else
            echo -e "${YELLOW}  Connector ${connector_name} status:${NC}"
            echo "$status_response" | grep -E '"state"|"worker_id"' | head -5
        fi
    fi
}

# Deploy all S3 sink connectors
deploy_connector "kafka/connectors/binance-s3-sink.json"
echo
deploy_connector "kafka/connectors/uniswap-s3-sink.json"
echo
deploy_connector "kafka/connectors/normalized-s3-sink.json"

echo
echo -e "${GREEN}Deployment process complete!${NC}"
echo

# Show connector status
echo -e "${YELLOW}Current connector status:${NC}"
connectors=$(curl -s "${CONNECT_URL}/connectors")

# Parse JSON array without jq
echo "$connectors" | tr -d '[]"' | tr ',' '\n' | while read connector; do
    if [ ! -z "$connector" ]; then
        status=$(curl -s "${CONNECT_URL}/connectors/${connector}/status" 2>/dev/null)
        if echo "$status" | grep -q "RUNNING"; then
            echo -e "  ${GREEN}${connector}: RUNNING${NC}"
        else
            state=$(echo "$status" | grep -oP '"state"\s*:\s*"\K[^"]*' | head -1)
            echo -e "  ${YELLOW}${connector}: ${state:-UNKNOWN}${NC}"
        fi
    fi
done
