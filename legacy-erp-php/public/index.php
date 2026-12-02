<?php
declare(strict_types=1);

header('Content-Type: application/json; charset=utf-8');

$method = $_SERVER['REQUEST_METHOD'] ?? 'GET';
$uri = parse_url($_SERVER['REQUEST_URI'] ?? '/', PHP_URL_PATH) ?: '/';
$eventsFile = sys_get_temp_dir() . '/erp_received_events.jsonl';

function logJson(string $level, string $message, array $context = []): void {
    $entry = array_merge([
        'timestamp' => gmdate('Y-m-d\TH:i:s\Z'),
        'level' => $level,
        'service' => 'legacy-erp-php',
        'message' => $message,
    ], $context);
    file_put_contents('php://stderr', json_encode($entry, JSON_UNESCAPED_SLASHES) . PHP_EOL);
}

function getHeaderValue(string $name): ?string {
    $key = 'HTTP_' . strtoupper(str_replace('-', '_', $name));
    if (isset($_SERVER[$key]) && trim((string)$_SERVER[$key]) !== '') {
        return trim((string)$_SERVER[$key]);
    }
    return null;
}

if ($method === 'GET' && ($uri === '/erp/health' || $uri === '/healthz')) {
    http_response_code(200);
    echo json_encode([
        'status' => 'ok',
        'service' => 'legacy-erp-php',
        'php_version' => PHP_VERSION,
        'timestamp' => gmdate('Y-m-d\TH:i:s\Z'),
    ]);
    exit;
}

if ($method === 'GET' && $uri === '/erp/events') {
    $events = [];
    if (is_file($eventsFile)) {
        $lines = file($eventsFile, FILE_IGNORE_NEW_LINES | FILE_SKIP_EMPTY_LINES) ?: [];
        $lines = array_slice($lines, -50);
        foreach (array_reverse($lines) as $line) {
            $decoded = json_decode($line, true);
            if (is_array($decoded)) {
                $events[] = $decoded;
            }
        }
    }
    http_response_code(200);
    echo json_encode([
        'count' => count($events),
        'events' => $events,
    ]);
    exit;
}

if ($method === 'POST' && $uri === '/erp/webhooks/payment') {
    $traceparent = getHeaderValue('Traceparent') ?? '';

    $rawFailureRate = getHeaderValue('X-Simulate-Failure-Rate') ?? (getenv('SIMULATE_FAILURE_RATE') ?: '0');
    $rawDelayMs = getHeaderValue('X-Simulate-Delay-Ms') ?? (getenv('SIMULATE_DELAY_MS') ?: '0');

    $failureRate = max(0.0, min(1.0, (float)$rawFailureRate));
    $delayMs = max(0, min(30000, (int)$rawDelayMs));

    $rawBody = file_get_contents('php://input') ?: '';
    $payload = json_decode($rawBody, true);

    if (!is_array($payload)) {
        logJson('warn', 'invalid webhook json payload', ['traceparent' => $traceparent]);
        http_response_code(400);
        echo json_encode([
            'error' => 'invalid_json',
            'message' => 'request body must be valid JSON',
        ]);
        exit;
    }

    $eventId = (string)($payload['event_id'] ?? 'unknown');
    $accountId = (string)($payload['account_id'] ?? 'unknown');

    if ($delayMs > 0) {
        logJson('info', 'simulating legacy ERP processing delay', [
            'event_id' => $eventId,
            'delay_ms' => $delayMs,
            'traceparent' => $traceparent,
        ]);
        usleep($delayMs * 1000);
    }

    $roll = mt_rand() / mt_getrandmax();
    if ($failureRate > 0.0 && $roll < $failureRate) {
        logJson('error', 'simulating legacy ERP 500 failure', [
            'event_id' => $eventId,
            'account_id' => $accountId,
            'failure_rate' => $failureRate,
            'roll' => round($roll, 4),
            'traceparent' => $traceparent,
        ]);
        http_response_code(500);
        echo json_encode([
            'error' => 'legacy_erp_unavailable',
            'message' => 'Simulated ERP 500 failure for retry/DLQ validation',
            'event_id' => $eventId,
        ]);
        exit;
    }

    $erpReference = 'ERP-' . strtoupper(bin2hex(random_bytes(6)));
    $record = [
        'erp_reference' => $erpReference,
        'received_at' => gmdate('Y-m-d\TH:i:s\Z'),
        'traceparent' => $traceparent,
        'event_id' => $eventId,
        'account_id' => $accountId,
        'entry_type' => $payload['entry_type'] ?? null,
        'amount_cents' => $payload['amount_cents'] ?? null,
        'balance_after_cents' => $payload['balance_after_cents'] ?? null,
    ];

    file_put_contents($eventsFile, json_encode($record, JSON_UNESCAPED_SLASHES) . PHP_EOL, FILE_APPEND | LOCK_EX);

    logJson('info', 'payment webhook accepted by legacy ERP', [
        'event_id' => $eventId,
        'account_id' => $accountId,
        'erp_reference' => $erpReference,
        'traceparent' => $traceparent,
    ]);

    http_response_code(200);
    echo json_encode([
        'status' => 'accepted',
        'erp_reference' => $erpReference,
        'event_id' => $eventId,
        'received_at' => $record['received_at'],
    ]);
    exit;
}

http_response_code(404);
echo json_encode([
    'error' => 'not_found',
    'message' => 'Route not found on Legacy ERP Simulator',
    'path' => $uri,
]);
