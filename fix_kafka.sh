#!/bin/bash

# Script to fix Kafka metadata issues automatically
# This script should be run when Kafka fails to start

echo "🔧 Fixing Kafka metadata issues..."

# Check if Kafka containers are running
KAFKA1_STATUS=$(docker inspect -f '{{.State.Status}}' kafka-broker-1 2>/dev/null)
KAFKA2_STATUS=$(docker inspect -f '{{.State.Status}}' kafka-broker-2 2>/dev/null)

if [ "$KAFKA1_STATUS" = "running" ] && [ "$KAFKA2_STATUS" = "running" ]; then
    echo "✅ Kafka brokers are already running!"
    exit 0
fi

echo "⚠️  Kafka brokers not running properly. Fixing..."

# Stop Kafka containers
echo "1. Stopping Kafka containers..."
docker compose down kafka-broker-1 kafka-broker-2 2>/dev/null

# Remove old volumes with metadata conflicts
echo "2. Removing conflicting volumes..."
docker volume rm bigdata2_kafka_data1 bigdata2_kafka_data2 2>/dev/null || echo "   Volumes already removed"

# Start Kafka again
echo "3. Starting Kafka brokers..."
docker compose up -d kafka-broker-1 kafka-broker-2

# Wait for Kafka to be ready
echo "4. Waiting for Kafka to be ready (30 seconds)..."
sleep 30

# Verify Kafka is running
KAFKA1_STATUS=$(docker inspect -f '{{.State.Status}}' kafka-broker-1 2>/dev/null)
KAFKA2_STATUS=$(docker inspect -f '{{.State.Status}}' kafka-broker-2 2>/dev/null)

if [ "$KAFKA1_STATUS" = "running" ] && [ "$KAFKA2_STATUS" = "running" ]; then
    echo "✅ Kafka brokers are now running successfully!"
    
    # Recreate topic if needed
    echo "5. Creating user_interactions topic..."
    docker exec kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:19091 \
        --create --if-not-exists --topic user_interactions \
        --replication-factor 1 --partitions 3 2>/dev/null
    
    echo "✅ All done! Kafka is ready to use."
else
    echo "❌ Failed to start Kafka. Check logs with: docker logs kafka-broker-1"
    exit 1
fi
