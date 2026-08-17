#!/bin/bash

set -e

export PATH=$PATH:/opt/kafka/bin

KAFKA_BOOTSTRAP=${KAFKA_BOOTSTRAP_SERVERS:-localhost:9092}

echo "Waiting for Kafka to be ready..."
sleep 10

echo "Creating topics..."

# Create transactions topic
kafka-topics.sh --bootstrap-server $KAFKA_BOOTSTRAP \
  --create --if-not-exists \
  --topic transactions \
  --partitions 3 \
  --replication-factor 1

# Create fraud-alerts topic
kafka-topics.sh --bootstrap-server $KAFKA_BOOTSTRAP \
  --create --if-not-exists \
  --topic fraud-alerts \
  --partitions 2 \
  --replication-factor 1

# List all topics
echo "Topics created:"
kafka-topics.sh --bootstrap-server $KAFKA_BOOTSTRAP --list

echo "Topic initialization complete!"