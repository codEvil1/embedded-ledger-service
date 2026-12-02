import http from 'k6/http';
import crypto from 'k6/crypto';
import { check, sleep } from 'k6';

export const options = {
  scenarios: {
    payment_webhooks: {
      executor: 'ramping-vus',
      startVUs: 2,
      stages: [
        { duration: '15s', target: 20 },
        { duration: '30s', target: 40 },
        { duration: '10s', target: 0 },
      ],
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<250'],
  },
};

const API_BASE = __ENV.API_BASE || 'http://localhost:8088';
const HMAC_SECRET = __ENV.WEBHOOK_HMAC_SECRET || 'dev-psp-hmac-secret';

export function setup() {
  const doc = '99' + String(Date.now()).slice(-12);
  const res = http.post(
    `${API_BASE}/v1/accounts`,
    JSON.stringify({ merchant_name: 'k6 Load Test Merchant', document: doc }),
    { headers: { 'Content-Type': 'application/json' } }
  );
  check(res, { 'account created (201)': (r) => r.status === 201 });
  const account = JSON.parse(res.body);

  // Seed initial balance so concurrent DEBITs succeed.
  sendSignedWebhook(account.id, `evt-k6-seed-${Date.now()}`, 'CREDIT', 10000000, '0.0');
  return { accountId: account.id };
}

function sendSignedWebhook(accountId, eventId, entryType, amountCents, failRate) {
  const body = JSON.stringify({
    event_id: eventId,
    account_id: accountId,
    entry_type: entryType,
    amount_cents: amountCents,
  });
  const ts = String(Math.floor(Date.now() / 1000));
  const sig = crypto.hmac('sha256', HMAC_SECRET, `${ts}.${body}`, 'hex');

  return http.post(`${API_BASE}/v1/webhooks/payments`, body, {
    headers: {
      'Content-Type': 'application/json',
      'X-Webhook-Timestamp': ts,
      'X-Signature-HMAC-SHA256': `sha256=${sig}`,
      'X-Simulate-Failure-Rate': failRate,
    },
  });
}

export default function (data) {
  const isDebit = __ITER % 3 === 0;
  const failRate = __ITER % 10 === 0 ? '1.0' : '0.0'; // 10% simulated ERP 500s
  const eventId = `evt-k6-${__VU}-${__ITER}-${Date.now()}`;

  const res = sendSignedWebhook(
    data.accountId,
    eventId,
    isDebit ? 'DEBIT' : 'CREDIT',
    isDebit ? 500 : 1000,
    failRate
  );

  check(res, {
    'webhook accepted (200)': (r) => r.status === 200,
  });
  sleep(0.05);
}
