#!/bin/bash

# Kafka health check and auto-restart script
# Run this periodically with cron or as a systemd service

LOG_FILE="/tmp/kafka_monitor.log"

check_kafka_health() {
    echo "[$(date)] Checking Kafka health..." >> "$LOG_FILE"
    
    # Check if containers exist
    if ! docker ps -a | grep -q "kafka-broker-1"; then
        echo "[$(date)] ❌ Kafka containers not found" >> "$LOG_FILE"
        return 1
    fi
    
    # Check if containers are running
    STATUS1=$(docker inspect -f '{{.State.Status}}' kafka-broker-1 2>/dev/null)
    STATUS2=$(docker inspect -f '{{.State.Status}}' kafka-broker-2 2>/dev/null)
    
    if [ "$STATUS1" != "running" ] || [ "$STATUS2" != "running" ]; then
        echo "[$(date)] ⚠️  Kafka not running. Status: broker-1=$STATUS1, broker-2=$STATUS2" >> "$LOG_FILE"
        return 1
    fi
    
    # Check if Kafka is responsive
    if ! docker exec kafka-broker-1 kafka-broker-api-versions --bootstrap-server localhost:9091 &>/dev/null; then
        echo "[$(date)] ⚠️  Kafka broker-1 not responsive" >> "$LOG_FILE"
        return 1
    fi
    
    echo "[$(date)] ✅ Kafka is healthy" >> "$LOG_FILE"
    return 0
}

restart_kafka() {
    echo "[$(date)] 🔄 Restarting Kafka due to health check failure..." >> "$LOG_FILE"
    
    # Run fix script
    /home/chinhtc574/bigdata2/fix_kafka.sh >> "$LOG_FILE" 2>&1
    
    if [ $? -eq 0 ]; then
        echo "[$(date)] ✅ Kafka restarted successfully" >> "$LOG_FILE"
        return 0
    else
        echo "[$(date)] ❌ Failed to restart Kafka" >> "$LOG_FILE"
        return 1
    fi
}

# Main execution
if ! check_kafka_health; then
    restart_kafka
fi

# Keep only last 100 lines of log
tail -n 100 "$LOG_FILE" > "$LOG_FILE.tmp" 2>/dev/null && mv "$LOG_FILE.tmp" "$LOG_FILE"
