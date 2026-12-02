<?php
declare(strict_types=1);

$startTime = microtime(true);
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
        'hmac_verification' => (getenv('ERP_WEBHOOK_HMAC_SECRET') ?: '') !== '' ? 'enabled' : 'disabled',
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
    if ($traceparent !== '') {
        header('X-Trace-Parent: ' . $traceparent);
    }

    $rawBody = file_get_contents('php://input') ?: '';

    // Verify HMAC-SHA256 signature if ERP_WEBHOOK_HMAC_SECRET is configured.
    $hmacSecret = getenv('ERP_WEBHOOK_HMAC_SECRET') ?: '';
    $hmacVerified = false;
    if ($hmacSecret !== '') {
        $sigHeader = getHeaderValue('X-Signature-HMAC-SHA256') ?? '';
        $tsHeader = getHeaderValue('X-Webhook-Timestamp') ?? '';
        $sigClean = str_starts_with($sigHeader, 'sha256=') ? substr($sigHeader, 7) : $sigHeader;

        if ($sigClean === '' || $tsHeader === '' || !ctype_digit($tsHeader)) {
            logJson('warn', 'missing or malformed HMAC headers', ['traceparent' => $traceparent]);
            http_response_code(401);
            echo json_encode(['error' => 'invalid_signature', 'message' => 'Missing HMAC signature or timestamp']);
            exit;
        }
        if (abs(time() - (int)$tsHeader) > 300) {
            logJson('warn', 'expired webhook HMAC timestamp', ['traceparent' => $traceparent]);
            http_response_code(401);
            echo json_encode(['error' => 'timestamp_expired', 'message' => 'Webhook timestamp outside 5m replay window']);
            exit;
        }
        $expected = hash_hmac('sha256', $tsHeader . '.' . $rawBody, $hmacSecret);
        if (!hash_equals($expected, strtolower($sigClean))) {
            logJson('warn', 'HMAC signature mismatch', ['traceparent' => $traceparent]);
            http_response_code(401);
            echo json_encode(['error' => 'invalid_signature', 'message' => 'HMAC signature verification failed']);
            exit;
        }
        $hmacVerified = true;
    }

    $rawFailureRate = getHeaderValue('X-Simulate-Failure-Rate') ?? (getenv('SIMULATE_FAILURE_RATE') ?: '0');
    $rawDelayMs = getHeaderValue('X-Simulate-Delay-Ms') ?? (getenv('SIMULATE_DELAY_MS') ?: '0');

    $failureRate = max(0.0, min(1.0, (float)$rawFailureRate));
    $delayMs = max(0, min(30000, (int)$rawDelayMs));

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
            'duration_ms' => round((microtime(true) - $startTime) * 1000, 2),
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
    $durationMs = round((microtime(true) - $startTime) * 1000, 2);
    $record = [
        'erp_reference' => $erpReference,
        'received_at' => gmdate('Y-m-d\TH:i:s\Z'),
        'hmac_verified' => $hmacVerified,
        'duration_ms' => $durationMs,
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
        'hmac_verified' => $hmacVerified,
        'duration_ms' => $durationMs,
        'traceparent' => $traceparent,
    ]);

    http_response_code(200);
    echo json_encode([
        'status' => 'accepted',
        'erp_reference' => $erpReference,
        'hmac_verified' => $hmacVerified,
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
