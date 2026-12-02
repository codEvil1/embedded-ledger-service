package http

import (
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	httpSwagger "github.com/swaggo/http-swagger/v2"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/bruno/embedded-ledger-service/internal/platform/observability"
	"github.com/bruno/embedded-ledger-service/internal/platform/security"
)

type RouterOptions struct {
	AdminAuthEnabled bool
	AdminAPIKey      string
	RateLimitEnabled bool
	RateLimitRPS     float64
	RateLimitBurst   int
}

func NewRouter(h *Handler, metrics *observability.Metrics, logger *slog.Logger) http.Handler {
	return NewRouterWithOptions(h, metrics, logger, RouterOptions{})
}

func NewRouterWithOptions(h *Handler, metrics *observability.Metrics, logger *slog.Logger, opts RouterOptions) http.Handler {
	r := chi.NewRouter()

	r.Use(middleware.RequestID)
	r.Use(middleware.RealIP)
	r.Use(middleware.Recoverer)
	r.Use(metricsAndLoggingMiddleware(metrics, logger))

	if opts.RateLimitEnabled {
		rl := NewRateLimiter(opts.RateLimitRPS, opts.RateLimitBurst, metrics)
		r.Use(rl.Middleware(true))
	}

	r.Get("/", h.DeveloperPortal)
	r.Get("/healthz", h.Healthz)
	r.Get("/readyz", h.Readyz)
	r.Handle("/metrics", promhttp.Handler())

	// Interactive Swagger UI
	r.Get("/swagger/*", httpSwagger.Handler(
		httpSwagger.URL("/swagger/doc.json"),
	))

	r.Route("/v1", func(r chi.Router) {
		r.Post("/accounts", h.CreateAccount)
		r.Get("/accounts/{id}/balance", h.GetBalance)
		r.Get("/accounts/{id}/statement", h.GetStatement)

		r.Post("/accounts/{id}/holds", h.CreateHold)
		r.Get("/accounts/{id}/holds", h.ListHolds)
		r.Post("/accounts/{id}/holds/{hold_id}/capture", h.CaptureHold)
		r.Post("/accounts/{id}/holds/{hold_id}/release", h.ReleaseHold)

		r.Post("/webhooks/payments", h.ReceivePaymentWebhook)

		r.Route("/admin", func(r chi.Router) {
			r.Use(security.RequireAdminAuth(opts.AdminAuthEnabled, opts.AdminAPIKey))
			r.Get("/dlq", h.ListFailedWebhooks)
			r.Post("/dlq/{id}/reprocess", h.ReprocessFailedWebhook)
			r.Post("/dlq/reprocess-batch", h.ReprocessDLQBatch)
			r.Get("/reconciliation", h.RunReconciliation)
		})
	})

	return otelhttp.NewHandler(r, "embedded-ledger-api",
		otelhttp.WithFilter(func(r *http.Request) bool {
			return r.URL.Path != "/healthz" && r.URL.Path != "/metrics"
		}),
	)
}

func metricsAndLoggingMiddleware(metrics *observability.Metrics, logger *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
			next.ServeHTTP(ww, r)

			status := ww.Status()
			if status == 0 {
				status = http.StatusOK
			}
			duration := time.Since(start)

			routePattern := chi.RouteContext(r.Context()).RoutePattern()
			if routePattern == "" {
				routePattern = r.URL.Path
			}

			if metrics != nil && r.URL.Path != "/metrics" {
				metrics.HTTPRequestsTotal.WithLabelValues(r.Method, routePattern, strconv.Itoa(status)).Inc()
				metrics.HTTPRequestDuration.WithLabelValues(r.Method, routePattern).Observe(duration.Seconds())
			}

			if logger != nil && r.URL.Path != "/healthz" && r.URL.Path != "/metrics" {
				observability.LoggerWithTrace(r.Context(), logger).Info("http request completed",
					"method", r.Method,
					"path", r.URL.Path,
					"route", routePattern,
					"status", status,
					"duration_ms", duration.Milliseconds(),
					"request_id", middleware.GetReqID(r.Context()),
				)
			}
		})
	}
}
