# ADR-003: Estratégia de Retry (Backoff Exponencial + Jitter) e Dead Letter Queue (DLQ)

- **Status:** Aceito
- **Data:** 2026-12-01

## Contexto
O ERP legado em PHP 8 é uma dependência externa instável, sujeita a erros `5xx`, lentidão severa e timeouts. Retentativas imediatas em loop causam *retry storms* (agravando indisponibilidades), enquanto descartar eventos falhos causa perda de conciliação financeira.

## Decisão
Implementamos uma política de resiliência em camadas no `WebhookDeliveryService`:
1. **Classificação de Erros:**
   - Erros transitórios (`HTTP 5xx`, `429`, `408`, timeouts e erros de rede) são retentados.
   - Erros permanentes (`4xx` como `400 Bad Request`) vão diretamente para a DLQ sem desperdiçar tentativas.
2. **Até 3 Tentativas com Backoff Exponencial + Jitter:**
   - Cálculo: `delay = min(base * 2^(attempt-1), max)` com *equal jitter* (`[50%, 100%]`) para evitar efeito manada (*thundering herd*).
3. **DLQ Dupla (Kafka + MySQL):**
   - Esgotadas as tentativas, o evento é publicado no tópico `finance.payment.settled.dlq` (com headers de diagnóstico `x-dlq-reason`, `x-dlq-attempts`, `x-original-event-id`) **e** persistido em `failed_webhooks` para consulta e operação.
   - O offset do tópico principal só é commitado após sucesso na entrega ou persistência confirmada na DLQ, impedindo *poison pills* de travarem a partição.
4. **Reprocessamento Operacional Seguro:**
   - `POST /v1/admin/dlq/{id}/reprocess` trava o registro em `failed_webhooks` (`FOR UPDATE`), marca como `REPROCESSED` e reinsere atomicamente o evento em `outbox_events`, reutilizando o pipeline normal com observabilidade completa.

## Consequências
- **Positivas:** Proteção contra quedas do ERP legado, zero perda de notificações, visibilidade operacional via API/Swagger/Grafana e recuperação com um único endpoint.
- **Trade-offs:** Durante retries síncronos no consumidor, a partição correspondente tem latência ligeiramente maior (mitigada pelo teto de 3 tentativas e timeout de 3s por chamada).
