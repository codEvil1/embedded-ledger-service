package kafka

import (
	"context"
	"errors"
	"log/slog"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	outboundkafka "github.com/bruno/embedded-ledger-service/internal/adapters/outbound/kafka"
	"github.com/bruno/embedded-ledger-service/internal/application"
)

type Consumer struct {
	reader          *kafkago.Reader
	deliveryService *application.WebhookDeliveryService
	logger          *slog.Logger
}

func NewConsumer(
	brokers []string,
	topic string,
	groupID string,
	deliveryService *application.WebhookDeliveryService,
	logger *slog.Logger,
) *Consumer {
	c, _ := NewConsumerWithSecurity(brokers, topic, groupID, outboundkafka.SecurityConfig{}, deliveryService, logger)
	return c
}

func NewConsumerWithSecurity(
	brokers []string,
	topic string,
	groupID string,
	sec outboundkafka.SecurityConfig,
	deliveryService *application.WebhookDeliveryService,
	logger *slog.Logger,
) (*Consumer, error) {
	dialer, err := outboundkafka.BuildDialer(sec)
	if err != nil {
		return nil, err
	}
	reader := kafkago.NewReader(kafkago.ReaderConfig{
		Brokers:        brokers,
		Topic:          topic,
		GroupID:        groupID,
		Dialer:         dialer,
		MinBytes:       1,
		MaxBytes:       10e6,
		MaxWait:        500 * time.Millisecond,
		CommitInterval: 0, // Explicit manual commit after delivery or DLQ persistence.
		StartOffset:    kafkago.FirstOffset,
	})
	return &Consumer{
		reader:          reader,
		deliveryService: deliveryService,
		logger:          logger,
	}, nil
}

func (c *Consumer) Run(ctx context.Context) {
	c.logger.Info("kafka consumer started",
		"topic", c.reader.Config().Topic,
		"group_id", c.reader.Config().GroupID,
	)

	for {
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || ctx.Err() != nil {
				c.logger.Info("kafka consumer shutting down")
				return
			}
			c.logger.Error("kafka fetch message error", "error", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(1 * time.Second):
			}
			continue
		}

		headers := make(map[string]string, len(msg.Headers))
		for _, h := range msg.Headers {
			headers[h.Key] = string(h.Value)
		}

		// Use a detached timeout context for in-flight message processing during graceful shutdown
		// so we finish committing or persisting to DLQ cleanly.
		processCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		err = c.deliveryService.DeliverPaymentSettled(processCtx, msg.Value, headers)
		cancel()

		if err != nil {
			c.logger.Error("failed processing kafka message (not committing offset)",
				"topic", msg.Topic,
				"partition", msg.Partition,
				"offset", msg.Offset,
				"error", err,
			)
			continue
		}

		commitCtx, commitCancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := c.reader.CommitMessages(commitCtx, msg); err != nil {
			c.logger.Error("failed committing kafka offset",
				"topic", msg.Topic,
				"partition", msg.Partition,
				"offset", msg.Offset,
				"error", err,
			)
		}
		commitCancel()
	}
}

func (c *Consumer) Close() error {
	return c.reader.Close()
}
