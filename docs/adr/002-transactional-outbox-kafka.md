# ADR-002: Transactional Outbox + Apache Kafka (KRaft)

- **Status:** Aceito
- **Data:** 2026-12-01

## Contexto
Após liquidar um pagamento no MySQL (`accounts` + `ledger_entries`), o serviço precisa notificar o ERP legado em PHP 8 via mensageria assíncrona. Publicar diretamente no Kafka durante a requisição HTTP cria o problema clássico de *Dual Write*:
- Se o commit no MySQL acontecer mas a publicação no Kafka falhar, o ERP nunca fica sabendo do pagamento.
- Se publicar no Kafka antes do commit e o banco falhar, o ERP recebe um evento fantasma.

## Decisão
Adotamos o padrão **Transactional Outbox** combinado com **Apache Kafka em modo KRaft** (sem Zookeeper):
1. A API Go grava `processed_events`, atualiza `accounts`, insere `ledger_entries` e grava o evento `payment.settled` em `outbox_events` (incluindo o W3C `trace_context` do OpenTelemetry) **na mesma transação ACID**.
2. O Worker (`cmd/worker`) executa polling periódico com `SELECT ... FOR UPDATE SKIP LOCKED` em `outbox_events WHERE status = 'PENDING'`, permitindo escalar múltiplos workers em paralelo sem publicar o mesmo lote em duplicidade.
3. O evento é publicado no tópico `finance.payment.settled` (particionado por `account_id` para preservar ordem por conta) propagando os headers de tracing distribuído (`traceparent`).

## Alternativas Consideradas
- **Publicação direta no Kafka dentro do handler HTTP:** Vulnerável a inconsistência de dual write e acopla a disponibilidade do PSP webhook à latência do broker.
- **CDC com Debezium:** Excelente em escala muito alta, mas adiciona infraestrutura pesada (Kafka Connect + conectores) para o escopo inicial. O relay em Go com `SKIP LOCKED` é simples, observável e fácil de operar.

## Consequências
- **Positivas:** Entrega *at-least-once* garantida, desacoplamento total entre liquidação financeira e integração com o legado, e rastreamento distribuído ponta a ponta (API -> Outbox -> Kafka -> Worker -> PHP ERP) no Jaeger.
- **Trade-offs:** Pequena latência assíncrona controlada por `OUTBOX_POLL_INTERVAL` (padrão `500ms`); consumidores downstream devem ser idempotentes por `event_id`.
