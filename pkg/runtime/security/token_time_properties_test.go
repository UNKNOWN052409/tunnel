package security

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

const tokenAliasSeconds19 = int64(1<<64 / 1_000_000_000)
const tokenAliasNanos19 = int64(1<<64 % 1_000_000_000)

func addTokenAlias19(t time.Time) time.Time {
	return time.Unix(t.Unix()+tokenAliasSeconds19, int64(t.Nanosecond())+tokenAliasNanos19).UTC()
}

func signedTokenWire19(t *testing.T, tm *TokenManager, token *Token) string {
	t.Helper()
	signature, err := tm.sign(token)
	if err != nil {
		t.Fatalf("sign token: %v", err)
	}
	return tokenWireWithSignature19(t, token, signature)
}

func historicalUnixNanoSignature19(t *testing.T, tm *TokenManager, token *Token) string {
	t.Helper()
	payload, err := json.Marshal(map[string]interface{}{
		"id":          token.ID,
		"type":        token.Type,
		"identity_id": token.IdentityID,
		"claims":      token.Claims,
		"issued_at":   token.IssuedAt.UnixNano(),
		"expires_at":  token.ExpiresAt.UnixNano(),
		"version":     token.Version,
	})
	if err != nil {
		t.Fatalf("marshal historical token payload: %v", err)
	}
	mac := hmac.New(sha256.New, tm.signing)
	_, _ = mac.Write(payload)
	return hex.EncodeToString(mac.Sum(nil))
}

func tokenWireWithSignature19(t *testing.T, token *Token, signature string) string {
	t.Helper()
	wireToken := token.Clone()
	wireToken.Signature = signature
	data, err := json.Marshal(wireToken)
	if err != nil {
		t.Fatalf("marshal token: %v", err)
	}
	return base64.RawURLEncoding.EncodeToString(data)
}

func newTimestampToken19(tm *TokenManager, issuedAt, expiresAt time.Time) *Token {
	return &Token{
		ID:         "identity-time",
		Type:       TokenSession,
		IdentityID: "identity-time",
		Claims:     map[string]string{"scope": "read"},
		IssuedAt:   issuedAt,
		ExpiresAt:  expiresAt,
		Version:    tm.version,
	}
}

func TestTokenExpiryTimestampAliasRejected19(t *testing.T) {
	tm := NewTokenManager()
	now := time.Unix(0, 0).UTC()
	tm.clock = func() time.Time { return now }
	token := newTimestampToken19(tm, now, now.Add(time.Hour))
	originalWire := signedTokenWire19(t, tm, token)

	tampered := token.Clone()
	tampered.ExpiresAt = addTokenAlias19(token.ExpiresAt)
	if historicalUnixNanoSignature19(t, tm, token) != historicalUnixNanoSignature19(t, tm, tampered) {
		t.Fatal("historical UnixNano encoding did not reproduce the expiry alias")
	}
	if _, err := tm.Verify(tokenWireWithSignature19(t, tampered, historicalUnixNanoSignature19(t, tm, tampered))); err == nil || !strings.Contains(err.Error(), "token signature mismatch") {
		t.Fatalf("+2^64 ns expiry alias was accepted: %v", err)
	}
	if _, err := tm.Verify(originalWire); err != nil {
		t.Fatalf("original token did not verify: %v", err)
	}
}

func TestTokenIssuedAtTimestampAliasRejected19(t *testing.T) {
	tm := NewTokenManager()
	now := time.Unix(0, 0).UTC()
	tm.clock = func() time.Time { return now }
	token := newTimestampToken19(tm, now, now.Add(time.Hour))

	tampered := token.Clone()
	tampered.IssuedAt = addTokenAlias19(token.IssuedAt)
	if historicalUnixNanoSignature19(t, tm, token) != historicalUnixNanoSignature19(t, tm, tampered) {
		t.Fatal("historical UnixNano encoding did not reproduce the issued-at alias")
	}
	if _, err := tm.Verify(tokenWireWithSignature19(t, tampered, historicalUnixNanoSignature19(t, tm, tampered))); err == nil || !strings.Contains(err.Error(), "token signature mismatch") {
		t.Fatalf("issued-at +2^64 ns alias was accepted: %v", err)
	}
}

func TestTokenTimestampJSONTimezoneRoundTrip19(t *testing.T) {
	tm := NewTokenManager()
	location := time.FixedZone("UTC-07", -7*60*60)
	issuedAt := time.Date(2026, time.June, 7, 8, 9, 10, 123456789, location)
	expiresAt := issuedAt.Add(90 * time.Minute)
	token := newTimestampToken19(tm, issuedAt, expiresAt)
	tm.clock = func() time.Time { return issuedAt.Add(time.Minute) }

	wire := signedTokenWire19(t, tm, token)
	data, err := base64.RawURLEncoding.DecodeString(wire)
	if err != nil {
		t.Fatalf("decode token wire: %v", err)
	}
	if !json.Valid(data) || !strings.Contains(string(data), "-07:00") {
		t.Fatalf("token JSON was not valid or did not preserve timezone offset: %s", data)
	}

	var decoded Token
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("unmarshal token: %v", err)
	}
	if !decoded.IssuedAt.Equal(issuedAt) || !decoded.ExpiresAt.Equal(expiresAt) {
		t.Fatalf("timestamp instant changed across JSON round-trip: issued=%v/%v expires=%v/%v", issuedAt, decoded.IssuedAt, expiresAt, decoded.ExpiresAt)
	}
	if decoded.IssuedAt.Format(time.RFC3339Nano) != issuedAt.Format(time.RFC3339Nano) || decoded.ExpiresAt.Format(time.RFC3339Nano) != expiresAt.Format(time.RFC3339Nano) {
		t.Fatalf("timestamp representation changed across JSON round-trip: issued=%s/%s expires=%s/%s", issuedAt.Format(time.RFC3339Nano), decoded.IssuedAt.Format(time.RFC3339Nano), expiresAt.Format(time.RFC3339Nano), decoded.ExpiresAt.Format(time.RFC3339Nano))
	}
	if _, err := tm.Verify(wire); err != nil {
		t.Fatalf("timezone-preserving JSON token did not verify: %v", err)
	}
}
