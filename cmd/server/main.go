package main

import (
    "log"
    "github.com/yourusername/go-kafka-server/internal/consumer"
    "github.com/yourusername/go-kafka-server/internal/producer"
)

func main() {
    // Initialize Kafka consumer
    kafkaConsumer, err := consumer.NewConsumer()
    if err != nil {
        log.Fatalf("Failed to create consumer: %v", err)
    }

    // Initialize Kafka producer
    kafkaProducer, err := producer.NewProducer()
    if err != nil {
        log.Fatalf("Failed to create producer: %v", err)
    }

    // Start consuming messages
    go kafkaConsumer.Start()

    // Example of sending a message
    err = kafkaProducer.SendMessage("example-topic", "Hello Kafka!")
    if err != nil {
        log.Fatalf("Failed to send message: %v", err)
    }

    // Keep the application running
    select {}
}