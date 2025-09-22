#!/bin/bash

set -e

echo "Initializing MinIO buckets..."

# Wait for MinIO to be ready
echo -n "Waiting for MinIO..."
for i in {1..30}; do
    if docker exec minio mc alias set local http://localhost:9000 admin minio_pass_123 2>/dev/null; then
        echo " ✓"
        break
    fi
    echo -n "."
    sleep 2
    if [ $i -eq 30 ]; then
        echo " Timeout"
        exit 1
    fi
done

# Create bucket
echo -n "Creating market-data bucket..."
docker exec minio mc mb --ignore-existing local/market-data 2>/dev/null || true


# List buckets to confirm
echo "Available buckets:"
docker exec minio mc ls local/ 2>/dev/null || echo "Could not list buckets"

echo "MinIO initialization complete"