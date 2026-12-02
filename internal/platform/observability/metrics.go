package observability

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

type Metrics struct {
	HTTPRequestsTotal        *prometheus.CounterVec
	HTTPRequestDuration      *prometheus.HistogramVec
	PaymentsProcessedTotal   *prometheus.CounterVec
	OutboxPublishedTotal     *prometheus.CounterVec
	WebhookDeliveryTotal     *prometheus.CounterVec
	WebhookDeliveryDuration  *prometheus.HistogramVec
	WebhookDLQTotal          prometheus.Counter
	DLQReprocessedTotal      prometheus.Counter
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
		PaymentsProcessedTotal: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "ledger_payments_processed_total",
			Help: "Total payment webhook events processed by entry type and outcome.",
		}, []string{"entry_type", "outcome"}),
		OutboxPublishedTotal: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "ledger_outbox_published_total",
			Help: "Total outbox events relayed to Kafka by topic and status.",
		}, []string{"topic", "status"}),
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
			Help: "Total failed webhooks re-enqueued via admin reprocess endpoint.",
		}),
	}
}
