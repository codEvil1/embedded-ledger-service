package observability

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

type Metrics struct {
	HTTPRequestsTotal            *prometheus.CounterVec
	HTTPRequestDuration          *prometheus.HistogramVec
	RateLimitedTotal             prometheus.Counter
	WebhookSignatureRejected     prometheus.Counter
	PaymentsProcessedTotal       *prometheus.CounterVec
	HoldsTotal                   *prometheus.CounterVec
	OutboxPublishedTotal         *prometheus.CounterVec
	OutboxPendingCount           prometheus.Gauge
	OutboxOldestPendingAgeSec    prometheus.Gauge
	OutboxCleanedTotal           prometheus.Counter
	WebhookDeliveryTotal         *prometheus.CounterVec
	WebhookDeliveryDuration      *prometheus.HistogramVec
	WebhookDLQTotal              prometheus.Counter
	DLQReprocessedTotal          prometheus.Counter
	CircuitBreakerState          prometheus.Gauge
	ReconciliationDiscrepancies  prometheus.Gauge
}

func NewMetrics(reg prometheus.Registerer) *Metrics {
	if reg == nil {
		reg = prometheus.DefaultRegisterer
	}
	factory := promauto.With(reg)

	return &Metrics{
		HTTPRequestsTotal: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "ledger_http_requests_total",
			Help: "Total HTTP requests handled by the API.",
		}, []string{"method", "route", "status"}),
		HTTPRequestDuration: factory.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "ledger_http_request_duration_seconds",
			Help:    "HTTP request latency in seconds.",
			Buckets: prometheus.DefBuckets,
		}, []string{"method", "route"}),
		RateLimitedTotal: factory.NewCounter(prometheus.CounterOpts{
			Name: "ledger_http_rate_limited_total",
			Help: "Total HTTP requests rejected by token bucket rate limiting.",
		}),
		WebhookSignatureRejected: factory.NewCounter(prometheus.CounterOpts{
			Name: "ledger_webhook_signature_rejected_total",
			Help: "Total inbound PSP webhooks rejected due to invalid HMAC signature or expired timestamp.",
		}),
		PaymentsProcessedTotal: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "ledger_payments_processed_total",
			Help: "Total payment webhook events processed by entry type and outcome.",
		}, []string{"entry_type", "outcome"}),
		HoldsTotal: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "ledger_account_holds_total",
			Help: "Total balance hold lifecycle operations (created, captured, released).",
		}, []string{"action"}),
		OutboxPublishedTotal: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "ledger_outbox_published_total",
			Help: "Total outbox events relayed to Kafka by topic and status.",
		}, []string{"topic", "status"}),
		OutboxPendingCount: factory.NewGauge(prometheus.GaugeOpts{
			Name: "ledger_outbox_pending_count",
			Help: "Current number of PENDING rows in outbox_events (Outbox lag).",
		}),
		OutboxOldestPendingAgeSec: factory.NewGauge(prometheus.GaugeOpts{
			Name: "ledger_outbox_oldest_pending_age_seconds",
			Help: "Age in seconds of the oldest PENDING row in outbox_events.",
		}),
		OutboxCleanedTotal: factory.NewCounter(prometheus.CounterOpts{
			Name: "ledger_outbox_cleaned_total",
			Help: "Total published outbox_events purged by retention archival job.",
		}),
		WebhookDeliveryTotal: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "ledger_erp_webhook_delivery_total",
			Help: "Total outbound ERP webhook delivery outcomes.",
		}, []string{"outcome"}),
		WebhookDeliveryDuration: factory.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "ledger_erp_webhook_delivery_duration_seconds",
			Help:    "Latency of outbound ERP webhook HTTP calls.",
			Buckets: prometheus.DefBuckets,
		}, []string{"outcome"}),
		WebhookDLQTotal: factory.NewCounter(prometheus.CounterOpts{
			Name: "ledger_erp_webhook_dlq_total",
			Help: "Total webhook events routed to the Dead Letter Queue.",
		}),
		DLQReprocessedTotal: factory.NewCounter(prometheus.CounterOpts{
			Name: "ledger_dlq_reprocessed_total",
			Help: "Total failed webhooks re-enqueued via admin reprocess endpoints.",
		}),
		CircuitBreakerState: factory.NewGauge(prometheus.GaugeOpts{
			Name: "ledger_erp_circuit_breaker_state",
			Help: "Current ERP HTTP circuit breaker state (0=closed, 1=half-open, 2=open).",
		}),
		ReconciliationDiscrepancies: factory.NewGauge(prometheus.GaugeOpts{
			Name: "ledger_reconciliation_discrepancies",
			Help: "Number of accounting discrepancies detected by automated reconciliation (must be 0).",
		}),
	}
}
