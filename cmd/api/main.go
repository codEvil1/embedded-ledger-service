package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	_ "github.com/bruno/embedded-ledger-service/docs"
	inboundhttp "github.com/bruno/embedded-ledger-service/internal/adapters/inbound/http"
	outboundkafka "github.com/bruno/embedded-ledger-service/internal/adapters/outbound/kafka"
	outboundmysql "github.com/bruno/embedded-ledger-service/internal/adapters/outbound/mysql"
	"github.com/bruno/embedded-ledger-service/internal/application"
	"github.com/bruno/embedded-ledger-service/internal/platform/config"
	"github.com/bruno/embedded-ledger-service/internal/platform/observability"
)

// @title           Embedded Ledger Service API
// @version         2.0.0
// @description     Microsserviço de Embedded Finance (Conta Digital & Webhooks) em Go com Arquitetura Hexagonal, Lock Pessimista, Double-Entry Accounting, Balance Holds, Reconciliação Contábil, Assinatura HMAC-SHA256, Transactional Outbox, Apache Kafka (KRaft) e OpenTelemetry.
// @contact.name    Embedded Finance Team
// @license.name    MIT
// @BasePath        /
func main() {
	cfg := config.Load()
	logger := observability.NewLogger(cfg.LogLevel, cfg.OTelServiceName+"-api")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTracer, err := observability.InitTracer(ctx, cfg.OTelServiceName+"-api", cfg.OTelOTLPEndpoint, cfg.OTelEnabled)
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

	if cfg.RunMigrations {
		if err := outboundmysql.RunMigrations(db, cfg.MigrationsPath); err != nil {
			logger.Error("failed to run database migrations", "error", err)
			os.Exit(1)
		}
		logger.Info("database migrations verified")
	}

	metrics := observability.NewMetrics(nil)

	accountRepo := outboundmysql.NewAccountRepository(db)
	settlementRepo := outboundmysql.NewLedgerSettlementRepository(db)
	holdRepo := outboundmysql.NewHoldRepository(db)
	reconciliationRepo := outboundmysql.NewReconciliationRepository(db)
	failedWebhookRepo := outboundmysql.NewFailedWebhookRepository(db)

	mysqlHealth := outboundmysql.NewDBHealthChecker(db)
	kafkaHealth := outboundkafka.NewBrokerHealthCheckerWithSecurity(cfg.KafkaBrokers, outboundkafka.SecurityConfig{
		TLSEnabled:    cfg.KafkaTLSEnabled,
		SASLMechanism: cfg.KafkaSASLMechanism,
		SASLUsername:  cfg.KafkaSASLUsername,
		SASLPassword:  cfg.KafkaSASLPassword,
	})

	accountSvc := application.NewAccountService(accountRepo)
	paymentSvc := application.NewPaymentWebhookService(settlementRepo, cfg.KafkaTopicPaymentSettled, metrics)
	holdSvc := application.NewHoldService(holdRepo, cfg.KafkaTopicPaymentSettled, metrics)
	adminDLQSvc := application.NewAdminDLQService(failedWebhookRepo, cfg.KafkaTopicPaymentSettled, metrics)
	reconciliationSvc := application.NewReconciliationService(reconciliationRepo, logger, metrics)

	handler := inboundhttp.NewHandler(accountSvc, paymentSvc, adminDLQSvc, mysqlHealth, kafkaHealth, logger).
		WithFintechServices(holdSvc, reconciliationSvc, cfg.WebhookHMACSecret, cfg.WebhookHMACRequired, metrics)

	router := inboundhttp.NewRouterWithOptions(handler, metrics, logger, inboundhttp.RouterOptions{
		AdminAuthEnabled: cfg.AdminAuthEnabled,
		AdminAPIKey:      cfg.AdminAPIKey,
		RateLimitEnabled: cfg.RateLimitEnabled,
		RateLimitRPS:     cfg.RateLimitRPS,
		RateLimitBurst:   cfg.RateLimitBurst,
	})

	srv := &http.Server{
		Addr:              fmt.Sprintf(":%s", cfg.APIPort),
		Handler:           router,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("api server listening",
			"port", cfg.APIPort,
			"rate_limit_enabled", cfg.RateLimitEnabled,
			"hmac_required", cfg.WebhookHMACRequired,
			"admin_auth_enabled", cfg.AdminAuthEnabled,
			"swagger_url", fmt.Sprintf("http://localhost:%s/swagger/index.html", cfg.APIPort),
		)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case <-ctx.Done():
		logger.Info("shutdown signal received, draining api server")
	case err := <-errCh:
		logger.Error("api server exited with error", "error", err)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("graceful shutdown failed", "error", err)
		os.Exit(1)
	}
	logger.Info("api server stopped cleanly")
}
