package consumer

import (
    "context"
    "log"
    "sync"
    "time"

    "github.com/IBM/sarama"
)

type Consumer struct {
    group    sarama.ConsumerGroup
    topics   []string
    messages chan *sarama.ConsumerMessage
    ready    chan struct{}
    ctx      context.Context
    cancel   context.CancelFunc
    wg       sync.WaitGroup
}

type consumerGroupHandler struct {
    messages chan *sarama.ConsumerMessage
    ready    chan struct{}
}

func (h *consumerGroupHandler) Setup(s sarama.ConsumerGroupSession) error {
    close(h.ready)
    return nil
}

func (h *consumerGroupHandler) Cleanup(s sarama.ConsumerGroupSession) error {
    return nil
}

func (h *consumerGroupHandler) ConsumeClaim(sess sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
    for msg := range claim.Messages() {
        // deliver message to the consumer
        select {
        case h.messages <- msg:
            sess.MarkMessage(msg, "")
        case <-sess.Context().Done():
            return nil
        }
    }
    return nil
}

func NewConsumer(brokers []string, groupID string, topics []string) (*Consumer, error) {
    cfg := sarama.NewConfig()
    cfg.Version = sarama.V2_1_0_0
    cfg.Consumer.Return.Errors = true
    cfg.Consumer.Offsets.Initial = sarama.OffsetNewest

    group, err := sarama.NewConsumerGroup(brokers, groupID, cfg)
    if err != nil {
        return nil, err
    }

    ctx, cancel := context.WithCancel(context.Background())

    c := &Consumer{
        group:    group,
        topics:   topics,
        messages: make(chan *sarama.ConsumerMessage, 100),
        ready:    make(chan struct{}),
        ctx:      ctx,
        cancel:   cancel,
    }

    c.wg.Add(1)
    go c.consumeLoop()

    return c, nil
}

func (c *Consumer) consumeLoop() {
    defer c.wg.Done()
    handler := &consumerGroupHandler{
        messages: c.messages,
        ready:    c.ready,
    }

    for {
        if err := c.group.Consume(c.ctx, c.topics, handler); err != nil {
            log.Printf("consumer error: %v", err)
            time.Sleep(time.Second)
        }
        if c.ctx.Err() != nil {
            return
        }
        // reset ready for next loop
        handler.ready = make(chan struct{})
    }
}

// ReadMessage returns the next message or context error.
func (c *Consumer) ReadMessage(ctx context.Context) (*sarama.ConsumerMessage, error) {
    select {
    case <-ctx.Done():
        return nil, ctx.Err()
    case msg := <-c.messages:
        return msg, nil
    }
}

func (c *Consumer) Close() error {
    c.cancel()
    c.wg.Wait()
    close(c.messages)
    return c.group.Close()
}