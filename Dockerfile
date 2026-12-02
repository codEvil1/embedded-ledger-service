# syntax=docker/dockerfile:1.7

FROM golang:1.24-alpine AS builder

RUN apk add --no-cache ca-certificates git tzdata

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY cmd/ ./cmd/
COPY internal/ ./internal/
COPY docs/ ./docs/
COPY migrations/ ./migrations/

RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/api ./cmd/api \
    && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/worker ./cmd/worker \
    && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/migrate ./cmd/migrate

# --- Base Runtime (Non-Root) ---
FROM alpine:3.21 AS runtime-base

RUN apk add --no-cache ca-certificates tzdata wget \
    && addgroup -g 10001 -S appgroup \
    && adduser -u 10001 -S appuser -G appgroup

WORKDIR /app

# --- API Image ---
FROM runtime-base AS api

COPY --from=builder /out/api /app/api
COPY --from=builder /src/migrations /app/migrations
RUN chown -R appuser:appgroup /app

USER appuser
EXPOSE 8080

HEALTHCHECK --interval=10s --timeout=3s --start-period=10s --retries=3 \
  CMD wget -qO- http://127.0.0.1:8080/healthz || exit 1

ENTRYPOINT ["/app/api"]

# --- Worker Image ---
FROM runtime-base AS worker

COPY --from=builder /out/worker /app/worker
RUN chown -R appuser:appgroup /app

USER appuser
EXPOSE 8081

HEALTHCHECK --interval=10s --timeout=3s --start-period=10s --retries=3 \
  CMD wget -qO- http://127.0.0.1:8081/healthz || exit 1

ENTRYPOINT ["/app/worker"]

# --- Migrate CLI Image ---
FROM runtime-base AS migrate

COPY --from=builder /out/migrate /app/migrate
COPY --from=builder /src/migrations /app/migrations
RUN chown -R appuser:appgroup /app

USER appuser
ENTRYPOINT ["/app/migrate"]
