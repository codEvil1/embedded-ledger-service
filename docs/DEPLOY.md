# Guia de Deploy em Nuvem — Padrão Bling / LWSA (AWS + Render + Railway)

Este projeto foi arquitetado para espelhar a operação real de **Embedded Finance (Conta Digital)** do **Bling (LWSA)**: desidratação de ERP legado PHP 8 para microsserviços Go na nuvem, com **MySQL 8.4 (TLS)**, **Apache Kafka (TLS + SASL/SCRAM)**, **Developer Portal (`/`)**, **Swagger UI (`/swagger/index.html`)** e **Observabilidade**.

---

## Opção 1 — AWS em Produção (Como o Bling opera hoje) — Terraform

A pasta [`deploy/terraform/aws/`](../deploy/terraform/aws/) provisiona a arquitetura completa na região `sa-east-1` (São Paulo):
- **VPC** com subnets públicas (ALB) e privadas (RDS + MSK)
- **Application Load Balancer (ALB)** com health check real em `GET /readyz`
- **Amazon ECS Fargate** rodando os containers non-root do `ghcr.io` com **Auto Scaling** por CPU (65%)
- **Amazon RDS MySQL 8.4** criptografado com backup automático (Multi-AZ em produção)
- **Amazon MSK Serverless (Apache Kafka)** gerenciado
- **CloudWatch Logs + Container Insights**

```bash
cd deploy/terraform/aws
terraform init
terraform plan -var="mysql_password=SUA_SENHA_FORTE"
terraform apply -var="mysql_password=SUA_SENHA_FORTE"
```

Ao final, o Terraform imprime `alb_public_url` e `swagger_url` prontos para acesso.

---

## Opção 2 — Deixar Online Hoje (Render + Aiven MySQL + Upstash/Confluent Kafka)

O arquivo [`render.yaml`](../render.yaml) usa os Dockerfiles dedicados [`build/Dockerfile.api`](../build/Dockerfile.api), [`build/Dockerfile.worker`](../build/Dockerfile.worker) e [`legacy-erp-php/Dockerfile`](../legacy-erp-php/Dockerfile).

1. Crie um **MySQL 8** gratuito/gerenciado (ex.: **Aiven Free MySQL** ou **Railway MySQL**).
2. Crie um **Kafka** gerenciado com SASL/SCRAM + TLS (ex.: **Confluent Cloud Free Tier** ou **Upstash Kafka**) e crie os tópicos:
   - `finance.payment.settled`
   - `finance.payment.settled.retry`
   - `finance.payment.settled.dlq`
3. No [Render](https://dashboard.render.com), clique em **New -> Blueprint**, selecione `codEvil1/embedded-ledger-service` e preencha as variáveis secretas (`MYSQL_*`, `KAFKA_*`, `ERP_WEBHOOK_HMAC_SECRET`).
4. Assim que subir, acesse a URL pública gerada pelo Render:
   - **`/`** -> Developer Portal com links diretos
   - **`/swagger/index.html`** -> Swagger interativo

---

## Opção 3 — Railway (Deploy em 2 minutos)

1. Crie um projeto no [Railway](https://railway.app) -> **Deploy from GitHub Repo** (`codEvil1/embedded-ledger-service`).
2. Adicione um plugin **MySQL** no mesmo projeto Railway e conecte um broker Kafka (Confluent/Upstash).
3. Aponte o serviço API para `build/Dockerfile.api` (porta `8080`, healthcheck `/healthz`) e o serviço Worker para `build/Dockerfile.worker`.

---

## Opção 4 — Expor seu Docker Local em 10 segundos (URL HTTPS pública para Demo/Entrevista)

Quer mostrar sua stack local rodando (API + Swagger + Grafana + Jaeger + PHP 8) com uma URL pública HTTPS **agora mesmo sem gastar nada**?

```powershell
# Instala o Cloudflare Tunnel (se ainda não tiver)
winget install --id Cloudflare.cloudflared

# Gera uma URL pública https://xxxx.trycloudflare.com apontando para sua API local:
cloudflared tunnel --url http://localhost:8088
```
