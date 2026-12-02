package kafka

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	kafkago "github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl"
	"github.com/segmentio/kafka-go/sasl/plain"
	"github.com/segmentio/kafka-go/sasl/scram"
)

type SecurityConfig struct {
	TLSEnabled    bool
	SASLMechanism string // "", "PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"
	SASLUsername  string
	SASLPassword  string
}

func BuildDialer(sec SecurityConfig) (*kafkago.Dialer, error) {
	dialer := &kafkago.Dialer{
		Timeout:   5 * time.Second,
		DualStack: true,
	}
	if sec.TLSEnabled {
		dialer.TLS = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	mech, err := buildSASL(sec)
	if err != nil {
		return nil, err
	}
	dialer.SASLMechanism = mech
	return dialer, nil
}

func buildTransport(sec SecurityConfig) (*kafkago.Transport, error) {
	transport := &kafkago.Transport{
		DialTimeout: 5 * time.Second,
	}
	if sec.TLSEnabled {
		transport.TLS = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	mech, err := buildSASL(sec)
	if err != nil {
		return nil, err
	}
	transport.SASL = mech
	return transport, nil
}

func buildSASL(sec SecurityConfig) (sasl.Mechanism, error) {
	switch strings.ToUpper(strings.TrimSpace(sec.SASLMechanism)) {
	case "":
		return nil, nil
	case "PLAIN":
		return plain.Mechanism{
			Username: sec.SASLUsername,
			Password: sec.SASLPassword,
		}, nil
	case "SCRAM-SHA-256":
		return scram.Mechanism(scram.SHA256, sec.SASLUsername, sec.SASLPassword)
	case "SCRAM-SHA-512":
		return scram.Mechanism(scram.SHA512, sec.SASLUsername, sec.SASLPassword)
	default:
		return nil, fmt.Errorf("unsupported KAFKA_SASL_MECHANISM: %s", sec.SASLMechanism)
	}
}

type Producer struct {
	brokers []string
	writer  *kafkago.Writer
}

func NewProducer(brokers []string) *Producer {
	p, _ := NewProducerWithSecurity(brokers, SecurityConfig{})
	return p
}

func NewProducerWithSecurity(brokers []string, sec SecurityConfig) (*Producer, error) {
	transport, err := buildTransport(sec)
	if err != nil {
		return nil, err
	}
	writer := &kafkago.Writer{
		Addr:                   kafkago.TCP(brokers...),
		Balancer:               &kafkago.Hash{},
		RequiredAcks:           kafkago.RequireAll,
		AllowAutoTopicCreation: true,
		BatchTimeout:           10 * time.Millisecond,
		WriteTimeout:           5 * time.Second,
		Transport:              transport,
	}
	return &Producer{
		brokers: brokers,
		writer:  writer,
	}, nil
}

func (p *Producer) Publish(ctx context.Context, topic, key string, payload json.RawMessage, headers map[string]string) error {
	kafkaHeaders := make([]kafkago.Header, 0, len(headers))
	for k, v := range headers {
		kafkaHeaders = append(kafkaHeaders, kafkago.Header{
			Key:   k,
			Value: []byte(v),
		})
	}

	msg := kafkago.Message{
		Topic:   topic,
		Key:     []byte(key),
		Value:   payload,
		Headers: kafkaHeaders,
		Time:    time.Now().UTC(),
	}
	if err := p.writer.WriteMessages(ctx, msg); err != nil {
		return fmt.Errorf("kafka write message to %s: %w", topic, err)
	}
	return nil
}

func (p *Producer) Close() error {
	return p.writer.Close()
}

type BrokerHealthChecker struct {
	brokers []string
	sec     SecurityConfig
}

func NewBrokerHealthChecker(brokers []string) *BrokerHealthChecker {
	return &BrokerHealthChecker{brokers: brokers}
}

func NewBrokerHealthCheckerWithSecurity(brokers []string, sec SecurityConfig) *BrokerHealthChecker {
	return &BrokerHealthChecker{brokers: brokers, sec: sec}
}

func (h *BrokerHealthChecker) Check(ctx context.Context) error {
	dialer, err := BuildDialer(h.sec)
	if err != nil {
		return fmt.Errorf("kafka dialer config: %w", err)
	}
	dialer.Timeout = 2 * time.Second

	var lastErr error
	for _, broker := range h.brokers {
		conn, err := dialer.DialContext(ctx, "tcp", broker)
		if err != nil {
			lastErr = err
			continue
		}
		_, err = conn.Brokers()
		_ = conn.Close()
		if err == nil {
			return nil
		}
		lastErr = err
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("no kafka brokers configured")
	}
	return fmt.Errorf("kafka health check failed: %w", lastErr)
}
