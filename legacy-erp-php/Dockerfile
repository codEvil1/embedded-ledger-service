FROM php:8.3-cli-alpine

RUN addgroup -g 10001 -S appgroup \
    && adduser -u 10001 -S appuser -G appgroup

WORKDIR /app
COPY public/ /app/public/

RUN chown -R appuser:appgroup /app

USER appuser

ENV PHP_CLI_SERVER_WORKERS=4 \
    SIMULATE_FAILURE_RATE=0.0 \
    SIMULATE_DELAY_MS=0

EXPOSE 8090

HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
  CMD wget -qO- http://127.0.0.1:8090/erp/health || exit 1

CMD ["php", "-S", "0.0.0.0:8090", "/app/public/index.php"]
