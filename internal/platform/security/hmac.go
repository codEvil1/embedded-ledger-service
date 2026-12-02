package security

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

const (
	HeaderSignature = "X-Signature-HMAC-SHA256"
	HeaderTimestamp = "X-Webhook-Timestamp"
	DefaultMaxSkew  = 5 * time.Minute
)

var (
	ErrMissingSignature = errors.New("missing webhook HMAC signature header")
	ErrMissingTimestamp = errors.New("missing webhook timestamp header")
	ErrInvalidTimestamp = errors.New("invalid webhook timestamp format")
	ErrTimestampExpired = errors.New("webhook timestamp outside replay protection window")
	ErrInvalidSignature = errors.New("invalid webhook HMAC signature")
)

// SignPayload computes a hex-encoded HMAC-SHA256 over "<unix_timestamp>.<payload>".
func SignPayload(secret string, timestamp int64, payload []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(strconv.FormatInt(timestamp, 10)))
	mac.Write([]byte("."))
	mac.Write(payload)
	return hex.EncodeToString(mac.Sum(nil))
}

// VerifyWebhookSignature validates HMAC-SHA256 signature and timestamp replay window.
func VerifyWebhookSignature(secret, signatureHeader, timestampHeader string, payload []byte, now time.Time, maxSkew time.Duration) error {
	sig := strings.TrimSpace(signatureHeader)
	sig = strings.TrimPrefix(sig, "sha256=")
	if sig == "" {
		return ErrMissingSignature
	}

	tsRaw := strings.TrimSpace(timestampHeader)
	if tsRaw == "" {
		return ErrMissingTimestamp
	}
	ts, err := strconv.ParseInt(tsRaw, 10, 64)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidTimestamp, err)
	}

	if maxSkew <= 0 {
		maxSkew = DefaultMaxSkew
	}
	diff := math.Abs(float64(now.UTC().Unix() - ts))
	if diff > maxSkew.Seconds() {
		return ErrTimestampExpired
	}

	expected := SignPayload(secret, ts, payload)
	if !hmac.Equal([]byte(strings.ToLower(sig)), []byte(expected)) {
		return ErrInvalidSignature
	}
	return nil
}
