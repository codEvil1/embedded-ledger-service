package security_test

import (
	"errors"
	"testing"
	"time"

	"github.com/bruno/embedded-ledger-service/internal/platform/security"
)

func TestHMACSignAndVerify(t *testing.T) {
	secret := "super-secret-psp-key"
	payload := []byte(`{"event_id":"evt-1","amount_cents":5000}`)
	now := time.Now().UTC()
	ts := now.Unix()

	sig := security.SignPayload(secret, ts, payload)

	if err := security.VerifyWebhookSignature(secret, "sha256="+sig, formatInt(ts), payload, now, 5*time.Minute); err != nil {
		t.Fatalf("expected valid signature, got %v", err)
	}

	// Tampered payload must fail.
	tampered := []byte(`{"event_id":"evt-1","amount_cents":99999}`)
	if err := security.VerifyWebhookSignature(secret, sig, formatInt(ts), tampered, now, 5*time.Minute); !errors.Is(err, security.ErrInvalidSignature) {
		t.Fatalf("expected ErrInvalidSignature, got %v", err)
	}

	// Expired timestamp (> 5m) must fail (replay protection).
	oldTS := now.Add(-10 * time.Minute).Unix()
	oldSig := security.SignPayload(secret, oldTS, payload)
	if err := security.VerifyWebhookSignature(secret, oldSig, formatInt(oldTS), payload, now, 5*time.Minute); !errors.Is(err, security.ErrTimestampExpired) {
		t.Fatalf("expected ErrTimestampExpired, got %v", err)
	}
}

func formatInt(v int64) string {
	return time.Unix(v, 0).UTC().Format("") + func() string {
		// simple decimal conversion without extra imports
		if v == 0 {
			return "0"
		}
		var b [20]byte
		i := len(b)
		for v > 0 {
			i--
			b[i] = byte('0' + v%10)
			v /= 10
		}
		return string(b[i:])
	}()
}
