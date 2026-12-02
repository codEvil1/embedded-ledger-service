package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	inboundkafka "github.com/bruno/embedded-ledger-service/internal/adapters/inbound/kafka"
	"github.com/bruno/embedded-ledger-service/internal/adapters/outbound/erpclient"
	outboundkafka "github.com/bruno/embedded-ledger-service/internal/adapters/outbound/kafka"
	outboundmysql "github.com/bruno/embedded-ledger-service/internal/adapters/outbound/mysql"
	"github.com/bruno/embedded-ledger-service/internal/application"
	"github.com/bruno/embedded-ledger-service/internal/platform/config"
	"github.com/bruno/embedded-ledger-service/internal/platform/observability"
)

func main() {
	cfg := config.Load()
	logger := observability.NewLogger(cfg.LogLevel, cfg.OTelServiceName+"-worker")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTracer, err := observability.InitTracer(ctx, cfg.OTelServiceName+"-worker", cfg.OTelOTLPEndpoint, cfg.OTelEnabled)
	if err != nil {
		logger.Warn("failed to initialize OpenTelemetry tracer, continuing with noop", "error", err)
	} else {
		defer func() {
			tCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = shutdownTracer(tCtx)
		}()
	}

	db, err := outboundmysql.Open(ctx, cfg.MySQLDSN())
	if err != nil {
		logger.Error("failed to connect to mysql", "error", err)
		os.Exit(1)
	}
	defer db.Close()

	metrics := observability.NewMetrics(nil)

	outboxRepo := outboundmysql.NewOutboxRepository(db)
	failedWebhookRepo := outboundmysql.NewFailedWebhookRepository(db)
	reconciliationRepo := outboundmysql.NewReconciliationRepository(db)
	kafkaSec := outboundkafka.SecurityConfig{
		TLSEnabled:    cfg.KafkaTLSEnabled,
		SASLMechanism: cfg.KafkaSASLMechanism,
		SASLUsername:  cfg.KafkaSASLUsername,
		SASLPassword:  cfg.KafkaSASLPassword,
	}
	kafkaProducer, err := outboundkafka.NewProducerWithSecurity(cfg.KafkaBrokers, kafkaSec)
	if err != nil {
		logger.Error("failed to initialize kafka producer", "error", err)
		os.Exit(1)
	}
	defer kafkaProducer.Close()

	erpHTTPClient := erpclient.NewHTTPClientWithOptions(erpclient.Options{
		Endpoint:                cfg.ERPWebhookURL,
		Timeout:                 cfg.ERPWebhookTimeout,
		HMACSecret:              cfg.ERPHMACSecret,
		CircuitBreakerThreshold: cfg.CircuitBreakerThreshold,
		CircuitBreakerTimeout:   cfg.CircuitBreakerTimeout,
		Metrics:                 metrics,
	})

	relaySvc := application.NewOutboxRelayService(
		outboxRepo,
		kafkaProducer,
		cfg.OutboxPollInterval,
		cfg.OutboxBatchSize,
		logger,
		metrics,
	)

	deliverySvc := application.NewWebhookDeliveryService(
		erpHTTPClient,
		kafkaProducer,
		failedWebhookRepo,
		cfg.KafkaTopicPaymentSettledDLQ,
		cfg.WebhookMaxAttempts,
		cfg.WebhookBackoffBase,
		cfg.WebhookBackoffMax,
		logger,
		metrics,
	)
	deliverySvc.WithAsyncRetry(cfg.KafkaTopicPaymentSettledRetry, cfg.WebhookAsyncRetry)

	reconciliationSvc := application.NewReconciliationService(reconciliationRepo, logger, metrics)

	primaryConsumer, err := inboundkafka.NewConsumerWithSecurity(
		cfg.KafkaBrokers,
		cfg.KafkaTopicPaymentSettled,
		cfg.KafkaConsumerGroup,
		kafkaSec,
		deliverySvc,
		logger,
	)
	if err != nil {
		logger.Error("failed to initialize primary kafka consumer", "error", err)
		os.Exit(1)
	}
	defer primaryConsumer.Close()

	var retryConsumer *inboundkafka.Consumer
	if cfg.WebhookAsyncRetry && cfg.KafkaTopicPaymentSettledRetry != "" {
		retryConsumer, err = inboundkafka.NewConsumerWithSecurity(
			cfg.KafkaBrokers,
			cfg.KafkaTopicPaymentSettledRetry,
			cfg.KafkaRetryConsumerGroup,
			kafkaSec,
			deliverySvc,
			logger,
		)
		if err != nil {
			logger.Error("failed to initialize retry kafka consumer", "error", err)
			os.Exit(1)
		}
		defer retryConsumer.Close()
	}

	// Operational HTTP server for Prometheus metrics and worker health probes.
	mysqlHealth := outboundmysql.NewDBHealthChecker(db)
	kafkaHealth := outboundkafka.NewBrokerHealthCheckerWithSecurity(cfg.KafkaBrokers, kafkaSec)

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if err := mysqlHealth.Check(r.Context()); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"status":"mysql_unhealthy"}`))
			return
		}
		if err := kafkaHealth.Check(r.Context()); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"status":"kafka_unhealthy"}`))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ready"}`))
	})

	opsServer := &http.Server{
		Addr:              fmt.Sprintf(":%s", cfg.WorkerMetricsPort),
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		relaySvc.Run(ctx)
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		relaySvc.RunRetentionCleanup(ctx, cfg.OutboxRetentionHours, cfg.OutboxCleanupInterval)
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		reconciliationSvc.RunPeriodic(ctx, cfg.ReconcileInterval)
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		primaryConsumer.Run(ctx)
	}()

	if retryConsumer != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			retryConsumer.Run(ctx)
		}()
	}

	go func() {
		logger.Info("worker metrics server listening",
			"port", cfg.WorkerMetricsPort,
			"async_retry", cfg.WebhookAsyncRetry,
			"circuit_breaker_threshold", cfg.CircuitBreakerThreshold,
		)
		if err := opsServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("worker metrics server error", "error", err)
		}
	}()

	<-ctx.Done()
	logger.Info("shutdown signal received, stopping worker loops")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	_ = opsServer.Shutdown(shutdownCtx)

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		logger.Info("worker stopped cleanly")
	case <-shutdownCtx.Done():
		logger.Warn("worker graceful shutdown timed out")
	}
}
