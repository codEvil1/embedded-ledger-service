# Guia de Deploy em Nuvem — Embedded Ledger Service

Este projeto foi construído com Dockerfiles **multi-stage non-root** (UID `10001`), health checks reais (`/healthz` e `/readyz`), graceful shutdown (`SIGINT`/`SIGTERM`) e pipelines de CI/CD prontos para nuvem.

## 1. Imagens Docker Disponíveis

O `Dockerfile` na raiz suporta 3 targets independentes:

| Target | Binário | Porta | Uso |
|---|---|---|---|
| `api` | `/app/api` | `8080` | API REST + Swagger + `/metrics` + Migrations automáticas |
| `worker` | `/app/worker` | `8081` | Outbox Relay + Kafka Consumer + `/metrics` |
| `migrate` | `/app/migrate` | — | Job pontual de migrations (`-direction=up/down/version`) |

E o simulador legado em `legacy-erp-php/Dockerfile`:
- Porta `8090`, PHP 8.3 CLI Alpine non-root com `PHP_CLI_SERVER_WORKERS=4`.

No GitHub Actions (`.github/workflows/cd.yml`), cada push na `main` ou tag `v*.*.*` publica automaticamente as imagens no **GitHub Container Registry (`ghcr.io`)**.

---

## 2. Deploy no Render (Blueprint `render.yaml`)

O arquivo [`render.yaml`](../render.yaml) na raiz configura os três serviços (`embedded-ledger-api`, `embedded-ledger-worker`, `legacy-erp-php`).

1. Provisione um banco **MySQL 8.4** gerenciado (ex.: PlanetScale, Aiven, AWS RDS ou Railway MySQL) e um broker **Kafka** (ex.: Confluent Cloud, Upstash Kafka ou Aiven Kafka).
2. No painel do Render, clique em **New -> Blueprint** e conecte o repositório.
3. Preencha as variáveis secretas (`sync: false`):
   - `MYSQL_HOST`, `MYSQL_USER`, `MYSQL_PASSWORD`
   - `KAFKA_BROKERS`
4. (Opcional) Copie o **Deploy Hook URL** do Render e salve em `Settings -> Secrets -> Actions -> RENDER_DEPLOY_HOOK_URL` no GitHub para deploy contínuo automático após o build no `cd.yml`.

---

## 3. Deploy no Railway (`railway.toml`)

1. Crie um novo projeto no Railway e adicione um serviço **MySQL 8** (ou externo) + **Kafka**.
2. Conecte o repositório criando dois serviços apontando para o mesmo repo:
   - **API:** `railway.toml` padrão (`target: api`), porta `8080`, healthcheck `/healthz`.
   - **Worker:** Override de Build Target para `worker` (ou Dockerfile target `worker`).
   - **Legacy ERP:** Root directory `legacy-erp-php`.
3. Configure as variáveis de ambiente seguindo [`.env.example`](../.env.example).

---

## 4. Deploy em AWS EC2 / VPS (Docker Compose de Produção)

1. Na instância EC2 (Ubuntu 24.04 + Docker Engine + Docker Compose v2):
   ```bash
   git clone <seu-repo> embedded-ledger-service
   cd embedded-ledger-service
   cp .env.example .env
   # Edite .env apontando MYSQL_HOST para RDS MySQL 8.4 e KAFKA_BROKERS para MSK/Confluent
   ```
2. Autentique no GHCR (se o repositório for privado) e suba os containers de produção com limites de CPU/RAM e rotação de logs:
   ```bash
   export GHCR_OWNER=seu-usuario-github
   export IMAGE_TAG=latest
   docker compose -f deploy/cloud/docker-compose.prod.yml pull
   docker compose -f deploy/cloud/docker-compose.prod.yml up -d
   ```
3. Coloque um **Application Load Balancer (ALB)** ou **Nginx/Caddy** com TLS na frente da porta `8080`, configurando o Target Group health check em `GET /readyz`.
