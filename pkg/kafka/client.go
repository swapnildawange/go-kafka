package kafka

import (
    "github.com/segmentio/kafka-go"
)

type KafkaClient struct {
    Writer *kafka.Writer
    Reader *kafka.Reader
}

func NewKafkaClient(brokerAddress string, topic string) *KafkaClient {
    writer := kafka.NewWriter(kafka.WriterConfig{
        Brokers: []string{brokerAddress},
        Topic:   topic,
    })

    reader := kafka.NewReader(kafka.ReaderConfig{
        Brokers: []string{brokerAddress},
        Topic:   topic,
        GroupID: "my-group",
    })

    return &KafkaClient{
        Writer: writer,
        Reader: reader,
    }
}

func (kc *KafkaClient) Close() error {
    if err := kc.Writer.Close(); err != nil {
        return err
    }
    return kc.Reader.Close()
}