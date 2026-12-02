# ADR-001: Ledger Imutável com Lock Pessimista (`SELECT ... FOR UPDATE`)

- **Status:** Aceito
- **Data:** 2026-12-01

## Contexto
Ao extrair o domínio de Conta Digital de um ERP legado (Strangler Fig Pattern), o microsserviço precisa garantir consistência financeira estrita sob alta concorrência: múltiplas notificações de pagamento (`CREDIT` e `DEBIT`) podem chegar simultaneamente para o mesmo lojista. Sem controle adequado de concorrência, ocorrem *lost updates*, *double spending* e saldos negativos.

## Decisão
1. **Valores monetários em inteiros (`BIGINT` em centavos):** Elimina erros de precisão de ponto flutuante.
2. **Ledger Append-Only (`ledger_entries`):** Cada movimentação gera um registro imutável com `amount_cents` e `balance_after_cents` para trilha de auditoria e extrato paginado.
3. **Lock Pessimista por Conta (`SELECT ... FOR UPDATE`):** Dentro da transação ACID (isolamento `READ COMMITTED`), a linha da conta em `accounts` é bloqueada exclusivamente antes de validar o saldo e aplicar o lançamento.
4. **Idempotência Transacional (`processed_events`):** `INSERT IGNORE INTO processed_events` ocorre na mesma transação; eventos repetidos retornam `200 OK` sem mutar o saldo.
5. **Restrição no Banco (`CHECK (balance_cents >= 0)`):** Segunda camada defensiva além da validação de domínio.

## Alternativas Consideradas
- **Optimistic Locking (`version` column):** Gera muitos retries sob alta contenção em contas "hot" (grandes lojistas), aumentando latência de cauda e complexidade no handler de webhook.
- **Lock distribuído em Redis (Redlock):** Adiciona dependência extra e não protege atomicamente contra falhas entre cache e banco relacional.

## Consequências
- **Positivas:** Garantia matemática de saldo exato e zero saldo negativo, validada por teste de integração com 20 goroutines concorrentes contra MySQL 8.4 real (`go test -race`).
- **Trade-offs:** Requisições simultâneas para a *mesma* conta são serializadas no banco; transações devem permanecer curtas (sem chamadas HTTP ou Kafka dentro da transação SQL).
