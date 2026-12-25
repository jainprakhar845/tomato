package auth

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jainprakhar845/tomato/internal/platform/clock"
)

const testSecret = "test-jwt-secret"

var baseTime = time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)

func newTestService(clk clock.Clock) *Service {
	return NewService(testSecret, clk)
}

func TestIssueAndAuthenticate_ValidTokenForEveryRole(t *testing.T) {
	clk := clock.NewFake(baseTime)
	svc := newTestService(clk)

	// Admin is the only role with a fixed subject and no city (A13).
	cases := []struct {
		role Role
		sub  string
		city string
	}{
		{role: RoleCustomer, sub: "actor-1", city: "city-1"},
		{role: RoleRestaurant, sub: "actor-1", city: "city-1"},
		{role: RoleRider, sub: "actor-1", city: "city-1"},
		{role: RoleAdmin, sub: AdminSubjectID, city: ""},
	}
	for _, tc := range cases {
		t.Run(string(tc.role), func(t *testing.T) {
			exp := baseTime.Add(time.Hour)
			token, err := svc.Issue(tc.sub, tc.role, tc.city, exp)
			if err != nil {
				t.Fatalf("Issue: %v", err)
			}

			p, err := svc.Authenticate(token)
			if err != nil {
				t.Fatalf("Authenticate: %v", err)
			}
			if p.ID != tc.sub || p.Role != tc.role || p.CityID != tc.city {
				t.Fatalf("principal = %+v, want id=%s role=%s city=%q", p, tc.sub, tc.role, tc.city)
			}

			// The plaintext token carries the three JWT segments; the payload
			// must carry exactly sub, role, city and exp.
			parts := strings.Split(token, ".")
			if len(parts) != 3 {
				t.Fatalf("token has %d segments, want 3", len(parts))
			}
			payload, err := base64.RawURLEncoding.DecodeString(parts[1])
			if err != nil {
				t.Fatalf("decode payload: %v", err)
			}
			got := string(payload)
			for _, want := range []string{
				`"sub":"` + tc.sub + `"`,
				`"role":"` + string(tc.role) + `"`,
				`"city":"` + tc.city + `"`,
				`"exp":` + itoa(exp.Unix()),
			} {
				if !strings.Contains(got, want) {
					t.Fatalf("payload = %s, want it to contain %s", got, want)
				}
			}
		})
	}
}

func TestAuthenticate_RejectsTamperedToken(t *testing.T) {
	clk := clock.NewFake(baseTime)
	svc := newTestService(clk)
	token, err := svc.Issue("actor-1", RoleCustomer, "city-1", baseTime.Add(time.Hour))
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	parts := strings.Split(token, ".")

	// Replace the payload with a valid-looking one for another role and keep
	// the original signature.
	otherPayload := base64.RawURLEncoding.EncodeToString([]byte(
		`{"sub":"actor-2","role":"admin","city":"city-2","exp":` + itoa(baseTime.Add(time.Hour).Unix()) + `}`,
	))
	tamperedPayload := parts[0] + "." + otherPayload + "." + parts[2]
	if _, err := svc.Authenticate(tamperedPayload); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("tampered payload error = %v, want ErrInvalidSignature", err)
	}

	// Flip the last character of the signature.
	sig := []byte(parts[2])
	if sig[len(sig)-1] == 'A' {
		sig[len(sig)-1] = 'B'
	} else {
		sig[len(sig)-1] = 'A'
	}
	tamperedSig := parts[0] + "." + parts[1] + "." + string(sig)
	if _, err := svc.Authenticate(tamperedSig); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("tampered signature error = %v, want ErrInvalidSignature", err)
	}
}

func TestAuthenticate_RejectsTokenSignedWithDifferentSecret(t *testing.T) {
	clk := clock.NewFake(baseTime)
	issuer := NewService("other-secret", clk)
	token, err := issuer.Issue("actor-1", RoleCustomer, "city-1", baseTime.Add(time.Hour))
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}

	_, err = newTestService(clk).Authenticate(token)
	if !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("error = %v, want ErrInvalidSignature", err)
	}
}

func TestAuthenticate_RejectsExpiredToken(t *testing.T) {
	clk := clock.NewFake(baseTime)
	svc := newTestService(clk)
	exp := baseTime.Add(time.Hour)
	token, err := svc.Issue("actor-1", RoleRider, "city-1", exp)
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}

	clk.Set(exp.Add(-time.Second))
	if _, err := svc.Authenticate(token); err != nil {
		t.Fatalf("token should still be valid one second before exp: %v", err)
	}

	// At the exact exp second the token is expired (exp <= now).
	clk.Set(exp)
	if _, err := svc.Authenticate(token); !errors.Is(err, ErrTokenExpired) {
		t.Fatalf("at exp: error = %v, want ErrTokenExpired", err)
	}

	clk.Set(exp.Add(time.Hour))
	if _, err := svc.Authenticate(token); !errors.Is(err, ErrTokenExpired) {
		t.Fatalf("after exp: error = %v, want ErrTokenExpired", err)
	}
}

func TestAuthenticate_RejectsMalformedTokens(t *testing.T) {
	clk := clock.NewFake(baseTime)
	svc := newTestService(clk)

	valid, err := svc.Issue("actor-1", RoleCustomer, "city-1", baseTime.Add(time.Hour))
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	parts := strings.Split(valid, ".")

	encode := base64.RawURLEncoding.EncodeToString
	sign := func(input string) string {
		mac := hmac.New(sha256.New, []byte(testSecret))
		_, _ = mac.Write([]byte(input))
		return encode(mac.Sum(nil))
	}
	build := func(header, payload string) string {
		input := encode([]byte(header)) + "." + encode([]byte(payload))
		return input + "." + sign(input)
	}

	tests := []struct {
		name  string
		token string
		want  error
	}{
		{name: "empty", token: "", want: ErrMalformedToken},
		{name: "one segment", token: "abc", want: ErrMalformedToken},
		{name: "two segments", token: parts[0] + "." + parts[1], want: ErrMalformedToken},
		{name: "four segments", token: valid + ".extra", want: ErrMalformedToken},
		{name: "empty header segment", token: "." + parts[1] + "." + parts[2], want: ErrMalformedToken},
		{name: "header not base64", token: "!!!." + parts[1] + "." + parts[2], want: ErrMalformedToken},
		{name: "header not json", token: build("not-json", `{}`), want: ErrMalformedToken},
		{name: "alg none", token: build(`{"alg":"none","typ":"JWT"}`, `{"sub":"a","role":"customer","city":"c","exp":1}`), want: ErrMalformedToken},
		{name: "alg HS512", token: build(`{"alg":"HS512","typ":"JWT"}`, `{"sub":"a","role":"customer","city":"c","exp":1}`), want: ErrMalformedToken},
		{name: "signature not base64", token: parts[0] + "." + parts[1] + ".!!!", want: ErrMalformedToken},
		{name: "payload not base64", token: build(`{"alg":"HS256","typ":"JWT"}`, `{}`) + "x", want: ErrInvalidSignature},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := svc.Authenticate(tt.token)
			if !errors.Is(err, tt.want) {
				t.Fatalf("error = %v, want %v", err, tt.want)
			}
		})
	}
}

func TestAuthenticate_RejectsInvalidClaims(t *testing.T) {
	clk := clock.NewFake(baseTime)
	svc := newTestService(clk)

	encode := base64.RawURLEncoding.EncodeToString
	sign := func(input string) string {
		mac := hmac.New(sha256.New, []byte(testSecret))
		_, _ = mac.Write([]byte(input))
		return encode(mac.Sum(nil))
	}
	build := func(payload string) string {
		input := encode([]byte(`{"alg":"HS256","typ":"JWT"}`)) + "." + encode([]byte(payload))
		return input + "." + sign(input)
	}
	future := itoa(baseTime.Add(time.Hour).Unix())

	tests := []struct {
		name    string
		payload string
		want    error
	}{
		{name: "missing sub", payload: `{"role":"customer","city":"c","exp":` + future + `}`, want: ErrInvalidClaims},
		{name: "missing city", payload: `{"sub":"a","role":"customer","exp":` + future + `}`, want: ErrInvalidClaims},
		{name: "missing exp", payload: `{"sub":"a","role":"customer","city":"c"}`, want: ErrInvalidClaims},
		{name: "missing role", payload: `{"sub":"a","city":"c","exp":` + future + `}`, want: ErrInvalidClaims},
		{name: "unknown role", payload: `{"sub":"a","role":"superuser","city":"c","exp":` + future + `}`, want: ErrInvalidClaims},
		{name: "admin with non-fixed sub", payload: `{"sub":"a","role":"admin","city":"","exp":` + future + `}`, want: ErrInvalidClaims},
		{name: "admin with missing sub", payload: `{"role":"admin","city":"","exp":` + future + `}`, want: ErrInvalidClaims},
		{name: "admin with a city", payload: `{"sub":"` + AdminSubjectID + `","role":"admin","city":"c","exp":` + future + `}`, want: ErrInvalidClaims},
		{name: "payload not json", payload: `not-json`, want: ErrMalformedToken},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := svc.Authenticate(build(tt.payload))
			if !errors.Is(err, tt.want) {
				t.Fatalf("error = %v, want %v", err, tt.want)
			}
		})
	}
}

func TestIssue_RejectsInvalidInput(t *testing.T) {
	svc := newTestService(clock.NewFake(baseTime))
	exp := baseTime.Add(time.Hour)

	tests := []struct {
		name string
		sub  string
		role Role
		city string
		exp  time.Time
	}{
		{name: "empty sub", sub: "", role: RoleCustomer, city: "c", exp: exp},
		{name: "empty city", sub: "a", role: RoleCustomer, city: "", exp: exp},
		{name: "admin with non-fixed sub", sub: "a", role: RoleAdmin, city: "", exp: exp},
		{name: "admin with a city", sub: AdminSubjectID, role: RoleAdmin, city: "c", exp: exp},
		{name: "unknown role", sub: "a", role: Role("unknown"), city: "c", exp: exp},
		{name: "empty role", sub: "a", role: Role(""), city: "c", exp: exp},
		{name: "zero exp", sub: "a", role: RoleCustomer, city: "c", exp: time.Time{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := svc.Issue(tt.sub, tt.role, tt.city, tt.exp); !errors.Is(err, ErrInvalidClaims) {
				t.Fatalf("error = %v, want ErrInvalidClaims", err)
			}
		})
	}
}

func TestAdminJWT(t *testing.T) {
	t.Run("round trip with the fixed subject and an empty city", func(t *testing.T) {
		clk := clock.NewFake(baseTime)
		svc := newTestService(clk)
		token, err := svc.Issue(AdminSubjectID, RoleAdmin, "", baseTime.Add(AdminTokenTTL))
		if err != nil {
			t.Fatalf("Issue: %v", err)
		}
		p, err := svc.Authenticate(token)
		if err != nil {
			t.Fatalf("Authenticate: %v", err)
		}
		if p.ID != AdminSubjectID || p.Role != RoleAdmin || p.CityID != "" {
			t.Fatalf("principal = %+v, want admin with id=%s and an empty city", p, AdminSubjectID)
		}
	})

	t.Run("expired admin JWT is rejected", func(t *testing.T) {
		clk := clock.NewFake(baseTime)
		svc := newTestService(clk)
		token, err := svc.Issue(AdminSubjectID, RoleAdmin, "", baseTime.Add(time.Hour))
		if err != nil {
			t.Fatalf("Issue: %v", err)
		}
		clk.Set(baseTime.Add(time.Hour))
		if _, err := svc.Authenticate(token); !errors.Is(err, ErrTokenExpired) {
			t.Fatalf("error = %v, want ErrTokenExpired", err)
		}
	})

	t.Run("signed admin JWT with another subject is rejected", func(t *testing.T) {
		svc := newTestService(clock.NewFake(baseTime))
		forged := signHS256(testSecret, `{"sub":"someone-else","role":"admin","city":"","exp":`+itoa(baseTime.Add(time.Hour).Unix())+`}`)
		if _, err := svc.Authenticate(forged); !errors.Is(err, ErrInvalidClaims) {
			t.Fatalf("error = %v, want ErrInvalidClaims", err)
		}
	})

	t.Run("signed admin JWT with a city is rejected", func(t *testing.T) {
		svc := newTestService(clock.NewFake(baseTime))
		forged := signHS256(testSecret, `{"sub":"`+AdminSubjectID+`","role":"admin","city":"c","exp":`+itoa(baseTime.Add(time.Hour).Unix())+`}`)
		if _, err := svc.Authenticate(forged); !errors.Is(err, ErrInvalidClaims) {
			t.Fatalf("error = %v, want ErrInvalidClaims", err)
		}
	})

	t.Run("plain strings are not admin tokens", func(t *testing.T) {
		svc := newTestService(clock.NewFake(baseTime))
		for _, token := range []string{"", "anything", AdminSubjectID} {
			if _, err := svc.Authenticate(token); !errors.Is(err, ErrMalformedToken) {
				t.Fatalf("token %q: error = %v, want ErrMalformedToken", token, err)
			}
		}
	})
}

func TestTokenTTLs_AdminOutlivesActors(t *testing.T) {
	if ActorTokenTTL != 24*time.Hour {
		t.Fatalf("ActorTokenTTL = %v, want 24h", ActorTokenTTL)
	}
	if AdminTokenTTL != 48*time.Hour {
		t.Fatalf("AdminTokenTTL = %v, want 48h", AdminTokenTTL)
	}
	if AdminTokenTTL <= ActorTokenTTL {
		t.Fatalf("AdminTokenTTL (%v) must be longer than ActorTokenTTL (%v)", AdminTokenTTL, ActorTokenTTL)
	}
}

func TestPrincipal_RolesAndContext(t *testing.T) {
	if _, ok := PrincipalFromContext(context.Background()); ok {
		t.Fatal("empty context returned a principal")
	}

	p := Principal{ID: "a", Role: RoleRider, CityID: "c"}
	if !p.HasRole(RoleCustomer, RoleRider) {
		t.Fatal("HasRole should accept a listed role")
	}
	if p.HasRole(RoleCustomer, RoleRestaurant) {
		t.Fatal("HasRole should reject roles not listed")
	}
	if p.HasRole() {
		t.Fatal("HasRole with no roles should be false")
	}

	ctx := WithPrincipal(context.Background(), p)
	got, ok := PrincipalFromContext(ctx)
	if !ok || got != p {
		t.Fatalf("PrincipalFromContext = %+v, %v; want %+v, true", got, ok, p)
	}
}

// signHS256 signs payload with secret using the HS256 header, for tests that
// need a JWT the service itself would refuse to issue.
func signHS256(secret, payload string) string {
	encode := base64.RawURLEncoding.EncodeToString
	input := encode([]byte(`{"alg":"HS256","typ":"JWT"}`)) + "." + encode([]byte(payload))
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(input))
	return input + "." + encode(mac.Sum(nil))
}

func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}
