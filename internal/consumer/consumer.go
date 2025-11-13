package consumer

import (
    "context"
    "github.com/segmentio/kafka-go"
    "log"
)

type Consumer struct {
    reader *kafka.Reader
}

func NewConsumer(brokerAddress string, topic string, groupID string) *Consumer {
    r := kafka.NewReader(kafka.ReaderConfig{
        Brokers:  []string{brokerAddress},
        Topic:    topic,
        GroupID:  groupID,
        MinBytes: 10e3, // 10KB
        MaxBytes: 10e6, // 10MB
    })
    return &Consumer{reader: r}
}

func (c *Consumer) ReadMessage(ctx context.Context) (kafka.Message, error) {
    msg, err := c.reader.ReadMessage(ctx)
    if err != nil {
        log.Printf("Error while reading message: %v", err)
        return kafka.Message{}, err
    }
    return msg, nil
}

func (c *Consumer) Close() error {
    return c.reader.Close()
}