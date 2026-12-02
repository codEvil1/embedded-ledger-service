package http

import "net/http"

const developerPortalHTML = `<!DOCTYPE html>
<html lang="pt-BR">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Embedded Ledger Service — Developer Portal</title>
  <style>
    :root { --bg: #0b1120; --card: #111827; --border: #1f2937; --text: #f3f4f6; --muted: #9ca3af; --accent: #10b981; --accent2: #3b82f6; }
    * { box-sizing: border-box; margin: 0; padding: 0; }
    body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; background: var(--bg); color: var(--text); line-height: 1.6; padding: 2rem 1rem; }
    .container { max-width: 960px; margin: 0 auto; }
    .badge { display: inline-block; background: rgba(16,185,129,0.15); color: var(--accent); border: 1px solid rgba(16,185,129,0.3); padding: 0.25rem 0.75rem; border-radius: 999px; font-size: 0.8rem; font-weight: 600; margin-bottom: 1rem; }
    h1 { font-size: 2.2rem; margin-bottom: 0.5rem; }
    p.subtitle { color: var(--muted); font-size: 1.05rem; margin-bottom: 2rem; max-width: 720px; }
    .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(260px, 1fr)); gap: 1rem; margin-bottom: 2rem; }
    .card { background: var(--card); border: 1px solid var(--border); border-radius: 12px; padding: 1.25rem; text-decoration: none; color: inherit; transition: border-color .2s, transform .2s; display: flex; flex-direction: column; gap: 0.5rem; }
    .card:hover { border-color: var(--accent); transform: translateY(-2px); }
    .card h2 { font-size: 1.1rem; color: var(--text); }
    .card p { font-size: 0.9rem; color: var(--muted); }
    .card span { margin-top: auto; color: var(--accent2); font-size: 0.85rem; font-weight: 600; }
    .pills { display: flex; flex-wrap: wrap; gap: 0.5rem; margin-top: 1.5rem; }
    .pill { background: #1e293b; color: #cbd5e1; padding: 0.3rem 0.7rem; border-radius: 6px; font-size: 0.8rem; font-family: ui-monospace, monospace; }
  </style>
</head>
<body>
  <div class="container">
    <div class="badge">Embedded Finance • Strangler Fig Architecture</div>
    <h1>Embedded Ledger Service</h1>
    <p class="subtitle">
      Microsserviço de Conta Digital &amp; Webhooks em Go (Arquitetura Hexagonal + DDD) com Double-Entry Accounting,
      Lock Pessimista (MySQL 8.4), Transactional Outbox, Apache Kafka (KRaft), Circuit Breaker, Retry Assíncrono,
      DLQ e Observabilidade com OpenTelemetry.
    </p>

    <div class="grid">
      <a class="card" href="/swagger/index.html">
        <h2>📘 Swagger / OpenAPI UI</h2>
        <p>Documentação interativa para testar criação de contas, webhooks HMAC, balance holds e DLQ.</p>
        <span>Abrir /swagger/index.html →</span>
      </a>
      <a class="card" href="/readyz">
        <h2>🩺 Readiness Probe</h2>
        <p>Validação em tempo real da conectividade com MySQL 8.4 e Apache Kafka.</p>
        <span>Verificar /readyz →</span>
      </a>
      <a class="card" href="/v1/admin/reconciliation">
        <h2>⚖️ Reconciliação Contábil</h2>
        <p>Auditoria em tempo real das partidas dobradas (DEBIT == CREDIT) e saldos das contas.</p>
        <span>Auditar /v1/admin/reconciliation →</span>
      </a>
      <a class="card" href="/v1/admin/dlq">
        <h2>🚨 Dead Letter Queue (DLQ)</h2>
        <p>Inspeção e reprocessamento (individual ou em lote) de webhooks com falha no ERP legado.</p>
        <span>Consultar /v1/admin/dlq →</span>
      </a>
      <a class="card" href="/metrics">
        <h2>📊 Prometheus Metrics</h2>
        <p>Métricas de latência, throughput, Outbox Lag, Circuit Breaker e Rate Limiting.</p>
        <span>Ver /metrics →</span>
      </a>
      <a class="card" href="https://github.com/codEvil1/embedded-ledger-service" target="_blank" rel="noopener">
        <h2>💻 Código-Fonte &amp; ADRs</h2>
        <p>Arquitetura, Terraform AWS (ECS Fargate, RDS, MSK), CI/CD GitHub Actions e testes k6.</p>
        <span>Abrir GitHub →</span>
      </a>
    </div>

    <div class="pills">
      <span class="pill">Go 1.24</span>
      <span class="pill">PHP 8.3 Legacy ERP</span>
      <span class="pill">MySQL 8.4</span>
      <span class="pill">Apache Kafka (KRaft / MSK)</span>
      <span class="pill">HMAC-SHA256</span>
      <span class="pill">Double-Entry Ledger</span>
      <span class="pill">gobreaker</span>
      <span class="pill">OpenTelemetry</span>
    </div>
  </div>
</body>
</html>
`

func (h *Handler) DeveloperPortal(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(developerPortalHTML))
}
