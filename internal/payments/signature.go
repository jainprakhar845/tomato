// Package payments implements payment webhook HMAC verification and atomic
// payment.succeeded processing (PLAN §9). It contains no HTTP types.
package payments

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"time"
)

// DefaultWebhookTolerance is the allowed clock skew between the webhook
// signature timestamp and the server clock (PLAN §9, §14).
const DefaultWebhookTolerance = 300 * time.Second

// Signature verification errors.
// ErrMalformedSignature maps to 400 VALIDATION_ERROR; ErrStaleTimestamp and
// ErrInvalidSignature map to 401 UNAUTHORIZED (PLAN §9).
var (
	ErrMalformedSignature = errors.New("malformed X-Signature header")
	ErrStaleTimestamp     = errors.New("webhook signature timestamp outside tolerance window")
	ErrInvalidSignature   = errors.New("invalid webhook signature")
)

// ParseSignatureHeader parses X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256>.
// It rejects missing, duplicate, or malformed t/v1 fields, non-hex v1 values,
// and digests that are not 32 bytes (SHA-256).
func ParseSignatureHeader(header string) (int64, []byte, error) {
	if strings.TrimSpace(header) == "" {
		return 0, nil, ErrMalformedSignature
	}

	var (
		hasT   bool
		hasV1  bool
		ts     int64
		sigHex string
	)

	for _, part := range strings.Split(header, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			return 0, nil, ErrMalformedSignature
		}
		k, v, found := strings.Cut(part, "=")
		if !found {
			return 0, nil, ErrMalformedSignature
		}
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		if k == "" || v == "" {
			return 0, nil, ErrMalformedSignature
		}

		switch k {
		case "t":
			if hasT {
				return 0, nil, ErrMalformedSignature
			}
			parsed, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				return 0, nil, ErrMalformedSignature
			}
			ts = parsed
			hasT = true
		case "v1":
			if hasV1 {
				return 0, nil, ErrMalformedSignature
			}
			sigHex = v
			hasV1 = true
		default:
			return 0, nil, ErrMalformedSignature
		}
	}

	if !hasT || !hasV1 {
		return 0, nil, ErrMalformedSignature
	}

	sig, err := hex.DecodeString(sigHex)
	if err != nil || len(sig) != sha256.Size {
		return 0, nil, ErrMalformedSignature
	}
	return ts, sig, nil
}

// ComputeSignature computes HMAC-SHA256(secret, "<t>.<rawBody>").
func ComputeSignature(secret string, timestamp int64, rawBody []byte) []byte {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(strconv.FormatInt(timestamp, 10)))
	_, _ = mac.Write([]byte("."))
	_, _ = mac.Write(rawBody)
	return mac.Sum(nil)
}

// VerifySignature parses header, checks |now - t| <= tolerance, and verifies
// HMAC-SHA256(secret, "<t>.<rawBody>") in constant time using hmac.Equal.
func VerifySignature(secret, header string, rawBody []byte, now time.Time, tolerance time.Duration) error {
	ts, sig, err := ParseSignatureHeader(header)
	if err != nil {
		return err
	}

	tolSec := int64(tolerance / time.Second)
	if !withinTolerance(ts, now.Unix(), tolSec) {
		return ErrStaleTimestamp
	}

	expected := ComputeSignature(secret, ts, rawBody)
	if !hmac.Equal(sig, expected) {
		return ErrInvalidSignature
	}
	return nil
}

// withinTolerance checks |ts - nowSec| <= tolSec without signed integer overflow.
func withinTolerance(ts, nowSec, tolSec int64) bool {
	if tolSec < 0 {
		return false
	}
	if ts >= nowSec {
		return uint64(ts)-uint64(nowSec) <= uint64(tolSec)
	}
	return uint64(nowSec)-uint64(ts) <= uint64(tolSec)
}
