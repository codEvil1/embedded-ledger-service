package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	AppEnv            string
	APIPort           string
	WorkerMetricsPort string
	LogLevel          string
	RunMigrations     bool
	MigrationsPath    string
	ShutdownTimeout   time.Duration

	// Security & Rate Limiting
	WebhookHMACSecret   string
	WebhookHMACRequired bool
	ERPHMACSecret       string
	AdminAuthEnabled    bool
	AdminAPIKey         string
	RateLimitEnabled    bool
	RateLimitRPS        float64
	RateLimitBurst      int

	// MySQL 8.4
	MySQLHost     string
	MySQLPort     string
	MySQLUser     string
	MySQLPassword string
	MySQLDatabase string
	MySQLTLSMode  string

	// Apache Kafka (KRaft / AWS MSK / Confluent Cloud)
	KafkaBrokers                  []string
	KafkaTLSEnabled               bool
	KafkaSASLMechanism            string
	KafkaSASLUsername             string
	KafkaSASLPassword             string
	KafkaTopicPaymentSettled      string
	KafkaTopicPaymentSettledRetry string
	KafkaTopicPaymentSettledDLQ   string
	KafkaConsumerGroup            string
	KafkaRetryConsumerGroup       string

	// Outbox Relay & Retention
	OutboxPollInterval    time.Duration
	OutboxBatchSize       int
	OutboxRetentionHours  int
	OutboxCleanupInterval time.Duration
	ReconcileInterval     time.Duration

	// ERP Webhook Client & Circuit Breaker
	ERPWebhookURL           string
	ERPWebhookTimeout       time.Duration
	WebhookMaxAttempts      int
	WebhookBackoffBase      time.Duration
	WebhookBackoffMax       time.Duration
	WebhookAsyncRetry       bool
	CircuitBreakerThreshold uint32
	CircuitBreakerTimeout   time.Duration

	// OpenTelemetry
	OTelServiceName  string
	OTelOTLPEndpoint string
	OTelEnabled      bool
}

func Load() Config {
	return Config{
		AppEnv:            getEnv("APP_ENV", "development"),
		APIPort:           getEnv("API_PORT", "8080"),
		WorkerMetricsPort: getEnv("WORKER_METRICS_PORT", "8081"),
		LogLevel:          getEnv("LOG_LEVEL", "info"),
		RunMigrations:     getEnvBool("RUN_MIGRATIONS", true),
		MigrationsPath:    getEnv("MIGRATIONS_PATH", "file://migrations"),
		ShutdownTimeout:   getEnvDuration("SHUTDOWN_TIMEOUT", 15*time.Second),

		WebhookHMACSecret:   getEnv("WEBHOOK_HMAC_SECRET", "dev-psp-hmac-secret"),
		WebhookHMACRequired: getEnvBool("WEBHOOK_HMAC_REQUIRED", false),
		ERPHMACSecret:       getEnv("ERP_WEBHOOK_HMAC_SECRET", "dev-erp-hmac-secret"),
		AdminAuthEnabled:    getEnvBool("ADMIN_AUTH_ENABLED", false),
		AdminAPIKey:         getEnv("ADMIN_API_KEY", "dev-admin-api-key"),
		RateLimitEnabled:    getEnvBool("RATE_LIMIT_ENABLED", true),
		RateLimitRPS:        getEnvFloat("RATE_LIMIT_RPS", 100),
		RateLimitBurst:      getEnvInt("RATE_LIMIT_BURST", 200),

		MySQLHost:     getEnv("MYSQL_HOST", "localhost"),
		MySQLPort:     getEnv("MYSQL_PORT", "3306"),
		MySQLUser:     getEnv("MYSQL_USER", "ledger"),
		MySQLPassword: getEnv("MYSQL_PASSWORD", "ledger_secret"),
		MySQLDatabase: getEnv("MYSQL_DATABASE", "embedded_ledger"),
		MySQLTLSMode:  getEnv("MYSQL_TLS_MODE", "false"),

		KafkaBrokers:                  splitCSV(getEnv("KAFKA_BROKERS", "localhost:9092")),
		KafkaTLSEnabled:               getEnvBool("KAFKA_TLS_ENABLED", false),
		KafkaSASLMechanism:            getEnv("KAFKA_SASL_MECHANISM", ""),
		KafkaSASLUsername:             getEnv("KAFKA_SASL_USERNAME", ""),
		KafkaSASLPassword:             getEnv("KAFKA_SASL_PASSWORD", ""),
		KafkaTopicPaymentSettled:      getEnv("KAFKA_TOPIC_PAYMENT_SETTLED", "finance.payment.settled"),
		KafkaTopicPaymentSettledRetry: getEnv("KAFKA_TOPIC_PAYMENT_SETTLED_RETRY", "finance.payment.settled.retry"),
		KafkaTopicPaymentSettledDLQ:   getEnv("KAFKA_TOPIC_PAYMENT_SETTLED_DLQ", "finance.payment.settled.dlq"),
		KafkaConsumerGroup:            getEnv("KAFKA_CONSUMER_GROUP", "embedded-ledger-erp-webhook-consumer"),
		KafkaRetryConsumerGroup:       getEnv("KAFKA_RETRY_CONSUMER_GROUP", "embedded-ledger-erp-webhook-retry-consumer"),

		OutboxPollInterval:    getEnvDuration("OUTBOX_POLL_INTERVAL", 500*time.Millisecond),
		OutboxBatchSize:       getEnvInt("OUTBOX_BATCH_SIZE", 20),
		OutboxRetentionHours:  getEnvInt("OUTBOX_RETENTION_HOURS", 168),
		OutboxCleanupInterval: getEnvDuration("OUTBOX_CLEANUP_INTERVAL", 10*time.Minute),
		ReconcileInterval:     getEnvDuration("RECONCILE_INTERVAL", 30*time.Second),

		ERPWebhookURL:           getEnv("ERP_WEBHOOK_URL", "http://localhost:8090/erp/webhooks/payment"),
		ERPWebhookTimeout:       getEnvDuration("ERP_WEBHOOK_TIMEOUT", 3*time.Second),
		WebhookMaxAttempts:      getEnvInt("WEBHOOK_MAX_ATTEMPTS", 3),
		WebhookBackoffBase:      getEnvDuration("WEBHOOK_BACKOFF_BASE", 500*time.Millisecond),
		WebhookBackoffMax:       getEnvDuration("WEBHOOK_BACKOFF_MAX", 5*time.Second),
		WebhookAsyncRetry:       getEnvBool("WEBHOOK_ASYNC_RETRY", true),
		CircuitBreakerThreshold: uint32(getEnvInt("CIRCUIT_BREAKER_THRESHOLD", 5)),
		CircuitBreakerTimeout:   getEnvDuration("CIRCUIT_BREAKER_TIMEOUT", 15*time.Second),

		OTelServiceName:  getEnv("OTEL_SERVICE_NAME", "embedded-ledger-service"),
		OTelOTLPEndpoint: getEnv("OTEL_EXPORTER_OTLP_ENDPOINT", "localhost:4317"),
		OTelEnabled:      getEnvBool("OTEL_ENABLED", false),
	}
}

func (c Config) MySQLDSN() string {
	dsn := fmt.Sprintf("%s:%s@tcp(%s:%s)/%s?parseTime=true&multiStatements=true&loc=UTC&charset=utf8mb4",
		c.MySQLUser, c.MySQLPassword, c.MySQLHost, c.MySQLPort, c.MySQLDatabase)
	if c.MySQLTLSMode != "" && c.MySQLTLSMode != "false" {
		dsn += "&tls=" + c.MySQLTLSMode
	}
	return dsn
}

func getEnv(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return parsed
}

func getEnvFloat(key string, fallback float64) float64 {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	parsed, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return fallback
	}
	return parsed
}

func getEnvBool(key string, fallback bool) bool {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	parsed, err := strconv.ParseBool(v)
	if err != nil {
		return fallback
	}
	return parsed
}

func getEnvDuration(key string, fallback time.Duration) time.Duration {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	parsed, err := time.ParseDuration(v)
	if err != nil {
		return fallback
	}
	return parsed
}

func splitCSV(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	if len(out) == 0 {
		return []string{"localhost:9092"}
	}
	return out
}
