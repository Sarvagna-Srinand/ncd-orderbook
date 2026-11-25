// Package auth issues and verifies HS256 JSON Web Tokens with the standard library.
package auth

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

var ErrInvalidToken = errors.New("invalid token")

type Signer struct {
	secret []byte
	ttl    time.Duration
}

func NewSigner(secret string, ttl time.Duration) *Signer {
	return &Signer{secret: []byte(secret), ttl: ttl}
}

type claims struct {
	Sub string `json:"sub"`
	Iat int64  `json:"iat"`
	Exp int64  `json:"exp"`
}

var b64 = base64.RawURLEncoding

// header is fixed, so the algorithm can never be chosen by the caller.
var header = b64.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`))

func (s *Signer) sign(msg string) string {
	m := hmac.New(sha256.New, s.secret)
	m.Write([]byte(msg))
	return b64.EncodeToString(m.Sum(nil))
}

func (s *Signer) TTL() time.Duration { return s.ttl }

func (s *Signer) Issue(subject string, now time.Time) string {
	payload, _ := json.Marshal(claims{Sub: subject, Iat: now.Unix(), Exp: now.Add(s.ttl).Unix()})
	msg := header + "." + b64.EncodeToString(payload)
	return msg + "." + s.sign(msg)
}

// Verify returns the subject (client code) of a valid, unexpired token.
func (s *Signer) Verify(token string, now time.Time) (string, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 || parts[0] != header {
		return "", ErrInvalidToken
	}
	want := s.sign(parts[0] + "." + parts[1])
	if !hmac.Equal([]byte(want), []byte(parts[2])) {
		return "", ErrInvalidToken
	}
	raw, err := b64.DecodeString(parts[1])
	if err != nil {
		return "", ErrInvalidToken
	}
	var c claims
	if err := json.Unmarshal(raw, &c); err != nil || c.Sub == "" || now.Unix() >= c.Exp {
		return "", ErrInvalidToken
	}
	return c.Sub, nil
}
