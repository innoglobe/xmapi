// Package auth checks the access tokens of callers. It can also make keys and
// tokens, but only for development: in production they come from an identity
// provider.
package auth

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/golang-jwt/jwt/v5"

	"github.com/innoglobe/xmapi/internal/config"
)

const (
	leeway           = 30 * time.Second // for clocks that do not agree
	maxSubjectLength = 255
)

// Caller is the user or program that a token was issued to.
type Caller struct {
	Subject string
	Scopes  []string
}

// HasScope tells whether the caller may do what the scope stands for.
func (c Caller) HasScope(scope string) bool { return slices.Contains(c.Scopes, scope) }

// Verifier checks tokens with the public key of their issuer.
type Verifier struct {
	key    *ecdsa.PublicKey
	parser *jwt.Parser
}

// NewVerifier reads the public key, so that a wrong path or key fails the start
// and not every request.
func NewVerifier(cfg config.Auth) (*Verifier, error) {
	key, err := readPublicKey(cfg.PublicKeyFile)
	if err != nil {
		return nil, err
	}
	return &Verifier{
		key: key,
		parser: jwt.NewParser(
			// Exactly one algorithm. Otherwise a token could choose "none", or an
			// algorithm that takes our public key for a shared secret.
			jwt.WithValidMethods([]string{jwt.SigningMethodES256.Alg()}),
			jwt.WithIssuer(cfg.Issuer),
			jwt.WithAudience(cfg.Audience),
			jwt.WithLeeway(leeway),
			jwt.WithExpirationRequired(),
		),
	}, nil
}

// Verify returns who a token belongs to. The error says why a token is not valid.
// It can quote a part of the claims, but nobody could use it as a token, so it
// can be logged.
func (v *Verifier) Verify(token string) (Caller, error) {
	var c claims
	_, err := v.parser.ParseWithClaims(token, &c, func(t *jwt.Token) (any, error) {
		if _, ok := t.Header["crit"]; ok { // RFC 7515, section 4.1.11
			return nil, errors.New("the token needs an extension that we do not have")
		}
		return v.key, nil
	})
	if err != nil {
		return Caller{}, fmt.Errorf("checking token: %w", err)
	}
	return Caller{Subject: c.Subject, Scopes: strings.Split(c.Scope, " ")}, nil
}

// claims is what we read from a token.
type claims struct {
	jwt.RegisteredClaims
	Scope string `json:"scope,omitempty"` // separated by spaces
}

// UnmarshalJSON is called by the parser, which would otherwise also read "SCOPE"
// as the scope, and take the last one of two subjects.
func (c *claims) UnmarshalJSON(data []byte) error {
	type plain claims // without this method
	return json.Unmarshal(data, (*plain)(c))
}

// Validate is called by the parser, in addition to its own checks. The subject
// goes into events and logs, and is a key of the rate limit.
func (c claims) Validate() error {
	switch {
	case c.Subject == "":
		return errors.New("sub claim is required")
	case utf8.RuneCountInString(c.Subject) > maxSubjectLength:
		return errors.New("sub claim is too long")
	case strings.ContainsFunc(c.Subject, unicode.IsControl):
		return errors.New("sub claim has control characters")
	}
	return nil
}

func readPublicKey(path string) (*ecdsa.PublicKey, error) {
	pem, err := os.ReadFile(path) //nolint:gosec // the operator chooses the path
	if err != nil {
		return nil, fmt.Errorf("reading public key: %w", err)
	}
	key, err := jwt.ParseECPublicKeyFromPEM(pem)
	if err != nil {
		return nil, fmt.Errorf("reading public key %q: %w", path, err)
	}
	if key.Curve != elliptic.P256() {
		return nil, fmt.Errorf("public key %q is for %s, but ES256 needs P-256", path, key.Curve.Params().Name)
	}
	return key, nil
}
