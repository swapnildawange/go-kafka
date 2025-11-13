package producer

import (
    "github.com/segmentio/kafka-go"
    "context"
    "log"
)

type Producer struct {
    writer *kafka.Writer
}

func NewProducer(brokerAddress string, topic string) *Producer {
    writer := kafka.NewWriter(kafka.WriterConfig{
        Brokers: []string{brokerAddress},
        Topic:   topic,
        Balancer: &kafka.LeastBytes{},
    })
    return &Producer{writer: writer}
}

func (p *Producer) SendMessage(ctx context.Context, key, value []byte) error {
    msg := kafka.Message{
        Key:   key,
        Value: value,
    }
    err := p.writer.WriteMessages(ctx, msg)
    if err != nil {
        log.Printf("failed to write message: %v", err)
        return err
    }
    return nil
}

func (p *Producer) Close() error {
    return p.writer.Close()
}