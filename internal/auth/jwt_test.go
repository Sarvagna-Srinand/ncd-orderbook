package auth

import (
	"strings"
	"testing"
	"time"
)

func TestTokenRoundTripAndRejection(t *testing.T) {
	s := NewSigner("a-secret-of-enough-length", time.Hour)
	now := time.Unix(1_800_000_000, 0)
	tok := s.Issue("AC10023", now)
	if sub, err := s.Verify(tok, now.Add(time.Minute)); err != nil || sub != "AC10023" {
		t.Fatalf("valid token rejected: %v %q", err, sub)
	}
	if _, err := s.Verify(tok, now.Add(2*time.Hour)); err == nil {
		t.Error("expired token accepted")
	}
	if _, err := NewSigner("another-secret-entirely", time.Hour).Verify(tok, now); err == nil {
		t.Error("token signed with another secret accepted")
	}
	parts := strings.Split(tok, ".")
	forged := parts[0] + "." + b64.EncodeToString([]byte(`{"sub":"AC99999","exp":9999999999}`)) + "." + parts[2]
	if _, err := s.Verify(forged, now); err == nil {
		t.Error("token with a swapped subject accepted")
	}
	none := b64.EncodeToString([]byte(`{"alg":"none"}`)) + "." + parts[1] + "."
	if _, err := s.Verify(none, now); err == nil {
		t.Error("alg=none token accepted")
	}
	for _, bad := range []string{"", "a.b", "a.b.c", tok + "x"} {
		if _, err := s.Verify(bad, now); err == nil {
			t.Errorf("garbage token %q accepted", bad)
		}
	}
}
