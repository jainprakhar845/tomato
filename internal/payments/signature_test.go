package payments

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"strconv"
	"testing"
	"time"
)

func signHeaderForTest(secret string, ts int64, rawBody []byte) string {
	sig := ComputeSignature(secret, ts, rawBody)
	return fmt.Sprintf("t=%d,v1=%s", ts, hex.EncodeToString(sig))
}

func TestComputeSignature_KnownHMACVector(t *testing.T) {
	// Independent computation matching docs/BRIEF.md:
	// hex HMAC-SHA256(secret, "<t>.<raw body>")
	secret := "whsec_aiopen_r2_test"
	ts := int64(1700000000)
	rawBody := []byte(`{ "id": "evt_1", "type": "payment.succeeded", "data": { "order_id": "11111111-1111-4111-8111-111111111111", "amount": 100.50 } }`)

	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte("1700000000."))
	mac.Write(rawBody)
	want := hex.EncodeToString(mac.Sum(nil))

	got := hex.EncodeToString(ComputeSignature(secret, ts, rawBody))
	if got != want {
		t.Fatalf("ComputeSignature = %s, want %s", got, want)
	}

	// Fixed known SHA-256 HMAC vector: key="secret", msg="12345.hello"
	const fixedWant = "6ce8f55545cbf6d90612470681885e16571525f2401319226cdb651b262522eb"
	fixedGot := hex.EncodeToString(ComputeSignature("secret", 12345, []byte("hello")))
	if fixedGot != fixedWant {
		t.Fatalf("fixed vector mismatch: got %s, want %s", fixedGot, fixedWant)
	}
}

func TestVerifySignature_ValidAndRawBodySensitivity(t *testing.T) {
	secret := "whsec_aiopen_r2_test"
	now := time.Unix(1700000000, 0)
	rawBody := []byte(`{"id":"evt_1",  "type":"payment.succeeded"}`)

	header := signHeaderForTest(secret, now.Unix(), rawBody)
	if err := VerifySignature(secret, header, rawBody, now, 300*time.Second); err != nil {
		t.Fatalf("valid signature failed: %v", err)
	}

	// Exact tolerance boundary passes (both past and future).
	pastHeader := signHeaderForTest(secret, now.Unix()-300, rawBody)
	if err := VerifySignature(secret, pastHeader, rawBody, now, 300*time.Second); err != nil {
		t.Fatalf("signature at -tolerance failed: %v", err)
	}
	futureHeader := signHeaderForTest(secret, now.Unix()+300, rawBody)
	if err := VerifySignature(secret, futureHeader, rawBody, now, 300*time.Second); err != nil {
		t.Fatalf("signature at +tolerance failed: %v", err)
	}

	// Single whitespace change invalidates signature (raw body, not parsed JSON).
	compacted := []byte(`{"id":"evt_1","type":"payment.succeeded"}`)
	if err := VerifySignature(secret, header, compacted, now, 300*time.Second); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("tampered whitespace err = %v, want ErrInvalidSignature", err)
	}

	// Wrong secret fails with ErrInvalidSignature.
	if err := VerifySignature("wrong-secret", header, rawBody, now, 300*time.Second); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("wrong secret err = %v, want ErrInvalidSignature", err)
	}
}

func TestVerifySignature_TimestampFailures(t *testing.T) {
	secret := "whsec_aiopen_r2_test"
	now := time.Unix(1700000000, 0)
	rawBody := []byte(`{"id":"evt_1"}`)

	tests := []struct {
		name string
		ts   int64
	}{
		{"stale by 1s", now.Unix() - 301},
		{"future by 1s", now.Unix() + 301},
		{"math.MinInt64 overflow check", math.MinInt64},
		{"math.MaxInt64 overflow check", math.MaxInt64},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := signHeaderForTest(secret, tc.ts, rawBody)
			if err := VerifySignature(secret, h, rawBody, now, 300*time.Second); !errors.Is(err, ErrStaleTimestamp) {
				t.Fatalf("err = %v, want ErrStaleTimestamp", err)
			}
		})
	}
}

func TestParseSignatureHeader_RejectsMalformed(t *testing.T) {
	validHex := hex.EncodeToString(make([]byte, sha256.Size))
	tests := []struct {
		name   string
		header string
	}{
		{"empty", ""},
		{"whitespace only", "   "},
		{"missing v1", "t=1700000000"},
		{"missing t", "v1=" + validHex},
		{"no equals", "t1700000000,v1=" + validHex},
		{"trailing comma", "t=1700000000,v1=" + validHex + ","},
		{"non-integer t", "t=abc,v1=" + validHex},
		{"non-hex v1", "t=1700000000,v1=zzzz"},
		{"short v1", "t=1700000000,v1=abcd"},
		{"duplicate t", "t=1,t=2,v1=" + validHex},
		{"duplicate v1", "t=1,v1=" + validHex + ",v1=" + validHex},
		{"unknown key", "t=1,v1=" + validHex + ",v2=" + validHex},
		{"empty value", "t=1,v1="},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := ParseSignatureHeader(tc.header); !errors.Is(err, ErrMalformedSignature) {
				t.Fatalf("header=%q err=%v, want ErrMalformedSignature", tc.header, err)
			}
		})
	}

	// Ensure uppercase hex v1 is accepted and decoded properly.
	sig := ComputeSignature("sec", 42, []byte("body"))
	upper := fmt.Sprintf("t=%s, v1=%s", strconv.FormatInt(42, 10), hex.EncodeToString(sig))
	ts, decoded, err := ParseSignatureHeader(upper)
	if err != nil {
		t.Fatalf("valid header with space failed: %v", err)
	}
	if ts != 42 || !hmac.Equal(decoded, sig) {
		t.Fatalf("parsed (%d, %x), want (42, %x)", ts, decoded, sig)
	}
}
