# Embedded Ledger Service (Conta Digital & Webhooks)

Microsserviço de **Embedded Finance (Conta Digital)** construído em **Go** aplicando **Arquitetura Hexagonal + DDD**, simulando a extração de um domínio financeiro de um ERP legado em **PHP 8.3** (*Strangler Fig Pattern*).

O projeto demonstra consistência financeira sob alta concorrência, idempotência transacional, **Transactional Outbox** com **Apache Kafka (KRaft)**, resiliência em webhooks com **Retry (Backoff Exponencial + Jitter) e Dead Letter Queue (DLQ)**, documentação interativa **Swagger (OpenAPI)** e observabilidade completa com **OpenTelemetry, Jaeger, Prometheus e Grafana**.

---

## Arquitetura

```mermaid
flowchart LR
    PSP[PSP / Adquirente] -->|POST /v1/webhooks/payments| API[Go API :8080\nHexagonal + Swagger]
    Admin[Operação / Admin] -->|GET/POST /v1/admin/dlq| API

    subgraph MySQL[MySQL 8.4 - Transação ACID]
        PE[(processed_events\nIdempotência)]
        ACC[(accounts\nSELECT FOR UPDATE)]
        LED[(ledger_entries\nAppend-only)]
        OUT[(outbox_events\nTransactional Outbox)]
        FW[(failed_webhooks\nDLQ Operacional)]
    end

    API --> MySQL

    subgraph Worker[Go Worker :8081]
        RELAY[Outbox Relay\nFOR UPDATE SKIP LOCKED]
        CONS[Kafka Consumer\nRetry + Backoff + Jitter]
    end

    OUT --> RELAY
    RELAY -->|Produce + W3C TraceContext| K1[[Kafka KRaft\nfinance.payment.settled]]
    K1 --> CONS
    CONS -->|POST /erp/webhooks/payment| ERP[Legacy ERP PHP 8.3 :8090\nSimula 500 & Timeout]
    CONS -->|Após 3 falhas| KDLQ[[Kafka DLQ\nfinance.payment.settled.dlq]]
    CONS -->|Persiste erro| FW

    API -.->|OTLP Traces| OTEL[OTel Collector :4317]
    Worker -.->|OTLP Traces| OTEL
    OTEL --> JAEGER[Jaeger UI :16686]
    PROM[Prometheus :9090] -->|Scrape /metrics| API
    PROM -->|Scrape /metrics| Worker
    GRAF[Grafana :3000\nDashboard Pré-Provisionado] --> PROM
    GRAF --> JAEGER
```

### Fluxo Transacional e Assíncrono

```mermaid
sequenceDiagram
    participant PSP
    participant API as Go API
    participant DB as MySQL 8.4
    participant Relay as Worker (Outbox Relay)
    participant Kafka as Kafka (KRaft)
    participant Consumer as Worker (Consumer)
    participant ERP as Legacy ERP (PHP 8.3)

    PSP->>API: POST /v1/webhooks/payments (event_id, CREDIT/DEBIT)
    API->>DB: BEGIN TX
    API->>DB: INSERT IGNORE processed_events (idempotência)
    API->>DB: SELECT ... FROM accounts WHERE id=? FOR UPDATE
    API->>DB: UPDATE accounts SET balance_cents=?
    API->>DB: INSERT ledger_entries
    API->>DB: INSERT outbox_events (com W3C trace_context)
    API->>DB: COMMIT TX
    API-->>PSP: 200 OK (SETTLED / ALREADY_PROCESSED)

    Relay->>DB: SELECT ... FROM outbox_events WHERE PENDING FOR UPDATE SKIP LOCKED
    Relay->>Kafka: Produce finance.payment.settled (headers: traceparent)
    Relay->>DB: UPDATE outbox_events SET status='PUBLISHED'

    Kafka->>Consumer: Consume finance.payment.settled
    loop Até 3 tentativas (Backoff Exponencial + Jitter)
        Consumer->>ERP: POST /erp/webhooks/payment
    end
    alt Falha após 3 tentativas
        Consumer->>Kafka: Produce finance.payment.settled.dlq
        Consumer->>DB: INSERT failed_webhooks
    end
```

---

## Stack & Estrutura do Projeto

```text
embedded-ledger-service/
├── cmd/
│   ├── api/                 # Servidor HTTP REST, Swagger UI, /metrics, /healthz, /readyz
│   ├── worker/              # Outbox Relay + Kafka Consumer + /metrics
│   └── migrate/             # CLI standalone de migrations (golang-migrate)
├── internal/
│   ├── domain/              # Entidades, regras de negócio, erros e portas (interfaces)
│   ├── application/         # Casos de uso (Accounts, PaymentWebhook, OutboxRelay, Delivery, AdminDLQ)
│   ├── adapters/
│   │   ├── inbound/http/    # Handlers Chi + DTOs + anotações Swagger
│   │   ├── inbound/kafka/   # Consumer Kafka com commit manual
│   │   └── outbound/
│   │       ├── mysql/       # Repositórios MySQL 8.4 + testes de integração (20 goroutines)
│   │       ├── kafka/       # Producer Kafka + healthcheck do broker
│   │       └── erpclient/   # HTTP Client instrumentado com OpenTelemetry
│   └── platform/
│       ├── config/          # Configuração por variáveis de ambiente
│       └── observability/   # OTel TracerProvider, W3C TraceContext, slog JSON e Prometheus
├── legacy-erp-php/          # Simulador ERP legado em PHP 8.3 (sem framework pesado)
├── migrations/              # Migrations versionadas MySQL 8.4 (up/down)
├── deploy/
│   ├── observability/       # OTel Collector, Prometheus e Grafana (datasources + dashboard)
│   └── cloud/               # docker-compose.prod.yml para EC2/VPS
├── docs/
│   ├── adr/                 # 3 ADRs arquiteturais
│   ├── DEPLOY.md            # Guia de deploy (Render, Railway, AWS EC2)
│   └── swagger.{json,yaml}  # OpenAPI gerado automaticamente via Swaggo
├── .github/workflows/       # Pipelines CI (lint, unit, integration MySQL -race, docker) e CD (GHCR)
├── scripts/demo.ps1         # Script PowerShell de demonstração ponta a ponta no Windows
├── Dockerfile               # Multi-stage non-root (targets: api, worker, migrate)
├── docker-compose.yml       # Stack completa compatível com Windows / Docker Desktop
├── render.yaml              # Render Blueprint
└── railway.toml             # Configuração Railway
```

---

## Execução Local (Docker Compose — Windows / Linux / macOS)

### 1. Subir toda a stack
```bash
docker compose up -d --build
```

### 2. URLs disponíveis localmente

| Serviço | URL | Credenciais |
|---|---|---|
| **Swagger UI (API Docs)** | http://localhost:8080/swagger/index.html | — |
| **API Health / Readiness** | http://localhost:8080/readyz | — |
| **API Metrics (Prometheus)** | http://localhost:8080/metrics | — |
| **Worker Metrics** | http://localhost:8081/metrics | — |
| **Legacy ERP PHP 8 (Health/Events)** | http://localhost:8090/erp/events | — |
| **Grafana (Dashboard Pré-Provisionado)** | http://localhost:3000 | `admin` / `admin` (ou anônimo) |
| **Jaeger (Distributed Tracing)** | http://localhost:16686 | — |
| **Prometheus** | http://localhost:9090 | — |

> No Windows PowerShell, você pode executar o roteiro completo automaticamente com:
> ```powershell
> .\scripts\demo.ps1
> ```

---

## Exemplos com `curl` (Happy Path, Idempotência, Falha/DLQ e Reprocessamento)

### 1. Verificar prontidão real (MySQL + Kafka)
```bash
curl -s http://localhost:8080/readyz
```

### 2. Criar uma conta digital para lojista
```bash
curl -s -X POST http://localhost:8080/v1/accounts \
  -H "Content-Type: application/json" \
  -d '{
    "merchant_name": "Loja Horizonte LTDA",
    "document": "12.345.678/0001-99"
  }'
```
Guarde o `id` retornado em `ACCOUNT_ID`.

### 3. Liquidar um pagamento (`CREDIT` de R\$ 150,00)
```bash
curl -s -X POST http://localhost:8080/v1/webhooks/payments \
  -H "Content-Type: application/json" \
  -d "{
    \"event_id\": \"evt-credit-001\",
    \"account_id\": \"${ACCOUNT_ID}\",
    \"entry_type\": \"CREDIT\",
    \"amount_cents\": 15000
  }"
```

### 4. Testar idempotência (reenviar exatamente o mesmo `event_id`)
Retorna `200 OK` com `"already_processed": true` e **não altera o saldo**:
```bash
curl -s -X POST http://localhost:8080/v1/webhooks/payments \
  -H "Content-Type: application/json" \
  -d "{
    \"event_id\": \"evt-credit-001\",
    \"account_id\": \"${ACCOUNT_ID}\",
    \"entry_type\": \"CREDIT\",
    \"amount_cents\": 15000
  }"
```

### 5. Simular falha `500` no ERP legado para testar Retry + Backoff + DLQ
O header `X-Simulate-Failure-Rate: 1.0` é propagado até o simulador PHP 8.3 (você também pode usar `X-Simulate-Delay-Ms: 4000` para simular timeout):
```bash
curl -s -X POST http://localhost:8080/v1/webhooks/payments \
  -H "Content-Type: application/json" \
  -H "X-Simulate-Failure-Rate: 1.0" \
  -d "{
    \"event_id\": \"evt-debit-dlq-001\",
    \"account_id\": \"${ACCOUNT_ID}\",
    \"entry_type\": \"DEBIT\",
    \"amount_cents\": 5000
  }"
```

Aguarde ~5 segundos para o Worker executar as 3 tentativas com backoff exponencial + jitter e enviar o evento para `finance.payment.settled.dlq` e `failed_webhooks`.

### 6. Inspecionar a DLQ e reprocessar o webhook falho
```bash
# Listar webhooks falhos
curl -s "http://localhost:8080/v1/admin/dlq?status=FAILED"

# Reprocessar usando o ID retornado acima (reinsere atomicamente no Outbox sem o header de falha)
curl -s -X POST "http://localhost:8080/v1/admin/dlq/${FAILED_WEBHOOK_ID}/reprocess"
```

### 7. Consultar saldo, extrato paginado e eventos recebidos no ERP PHP 8
```bash
curl -s "http://localhost:8080/v1/accounts/${ACCOUNT_ID}/balance"
curl -s "http://localhost:8080/v1/accounts/${ACCOUNT_ID}/statement?page=1&page_size=20"
curl -s "http://localhost:8090/erp/events"
```

---

## Testes Unitários e de Concorrência (`go test -race`)

### Testes unitários
```bash
go test -race -v ./...
```

### Teste de integração de concorrência (20 goroutines contra MySQL 8.4 real)
Com o MySQL do Docker Compose em execução:
```bash
TEST_MYSQL_DSN="ledger:ledger_secret@tcp(127.0.0.1:3306)/embedded_ledger?parseTime=true&multiStatements=true&loc=UTC&charset=utf8mb4" \
  go test -race -tags=integration -v -count=1 ./...
```

> **Windows sem GCC/MinGW:** rode o detector de race dentro de um container `golang:1.24` conectado à rede do Docker Compose:
> ```powershell
> docker run --rm --network embedded-ledger-service_ledger-net `
>   -v "${PWD}:/src" -w /src `
>   -e TEST_MYSQL_DSN="ledger:ledger_secret@tcp(mysql:3306)/embedded_ledger?parseTime=true&multiStatements=true&loc=UTC&charset=utf8mb4" `
>   golang:1.24 go test -race -tags=integration -v -count=1 ./...
> ```

---

## Decisões Arquiteturais (ADRs)

- [ADR-001: Ledger Imutável com Lock Pessimista (`SELECT ... FOR UPDATE`)](docs/adr/001-ledger-pessimistic-locking.md)
- [ADR-002: Transactional Outbox + Apache Kafka (KRaft)](docs/adr/002-transactional-outbox-kafka.md)
- [ADR-003: Estratégia de Retry (Backoff Exponencial + Jitter) e DLQ](docs/adr/003-retry-dlq-strategy.md)

## Deploy em Nuvem

Consulte o guia completo em [docs/DEPLOY.md](docs/DEPLOY.md) para deploy no **Render**, **Railway** e **AWS EC2**.
