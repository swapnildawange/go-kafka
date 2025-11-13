#!/bin/bash

# This script is used to start the Kafka server.
# Set up environment variables
export KAFKA_BROKER_ADDRESS="localhost:9092"
export CONSUMER_GROUP_ID="my-consumer-group"

# Start the Kafka server
go run ./cmd/server/main.go