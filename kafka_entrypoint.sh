#!/bin/bash
# Kafka startup script with automatic metadata cleanup

set -e

# Check if metadata exists and is valid
META_PROPERTIES="/var/lib/kafka/data/meta.properties"

if [ -f "$META_PROPERTIES" ]; then
    echo "Found existing meta.properties, checking validity..."
    
    # Try to connect to Zookeeper to get cluster ID
    CLUSTER_ID=$(timeout 5 kafka-cluster cluster-id --bootstrap-server localhost:9092 2>/dev/null || echo "")
    
    if [ -z "$CLUSTER_ID" ]; then
        echo "⚠️  Cannot determine cluster ID, cleaning up old metadata..."
        rm -rf /var/lib/kafka/data/*
        echo "✅ Metadata cleaned, Kafka will initialize fresh"
    fi
fi

# Start Kafka with original entrypoint
exec /etc/confluent/docker/run
