package auth

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/innoglobe/xmapi/internal/config"
)

// EnsureKeys creates a key pair for development. Files that exist are never
// changed, so that tokens stay valid when it runs again.
func EnsureKeys(privatePath, publicPath string) error {
	key, err := readPrivateKey(privatePath)
	if errors.Is(err, fs.ErrNotExist) {
		key, err = createPrivateKey(privatePath, publicPath)
	}
	if err != nil {
		return err
	}

	public, err := readPublicKey(publicPath)
	if errors.Is(err, fs.ErrNotExist) {
		return writePublicKey(publicPath, &key.PublicKey)
	}
	if err != nil {
		return err
	}
	if !public.Equal(&key.PublicKey) {
		return fmt.Errorf("public key %q does not belong to private key %q", publicPath, privatePath)
	}
	return nil
}

// Mint returns a token for development. It takes the issuer and the audience
// from the configuration of the API, so the API accepts it.
func Mint(cfg config.Auth, privatePath, subject, scope string, ttl time.Duration) (string, error) {
	key, err := readPrivateKey(privatePath)
	if err != nil {
		return "", err
	}
	now := time.Now()
	token, err := jwt.NewWithClaims(jwt.SigningMethodES256, claims{
		Issuer:    cfg.Issuer,
		Audience:  jwt.ClaimStrings{cfg.Audience},
		Subject:   subject,
		IssuedAt:  jwt.NewNumericDate(now),
		ExpiresAt: jwt.NewNumericDate(now.Add(ttl)),
		Scope:     scope,
	}).SignedString(key)
	if err != nil {
		return "", fmt.Errorf("signing token: %w", err)
	}
	return token, nil
}

func readPrivateKey(path string) (*ecdsa.PrivateKey, error) {
	content, err := os.ReadFile(path) //nolint:gosec // the user chooses the path
	if err != nil {
		return nil, fmt.Errorf("reading private key: %w", err)
	}
	key, err := jwt.ParseECPrivateKeyFromPEM(content)
	if err != nil {
		return nil, fmt.Errorf("reading private key %q: %w", path, err)
	}
	return key, nil
}

// createPrivateKey refuses to work next to a public key. That key could belong
// to a real issuer, and we could not make tokens for it.
func createPrivateKey(path, publicPath string) (*ecdsa.PrivateKey, error) {
	if _, err := os.Stat(publicPath); err == nil {
		return nil, fmt.Errorf("public key %q exists, but not its private key %q", publicPath, path)
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("creating private key: %w", err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, fmt.Errorf("encoding private key: %w", err)
	}
	return key, writeKey(path, "PRIVATE KEY", der, 0o600)
}

func writePublicKey(path string, key *ecdsa.PublicKey) error {
	der, err := x509.MarshalPKIXPublicKey(key)
	if err != nil {
		return fmt.Errorf("encoding public key: %w", err)
	}
	return writeKey(path, "PUBLIC KEY", der, 0o644) // the API can run as another user
}

// writeKey creates the file and never replaces one.
func writeKey(path, kind string, der []byte, mode fs.FileMode) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil { //nolint:gosec // the public key is in there too
		return fmt.Errorf("creating key directory: %w", err)
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode) //nolint:gosec // the user chooses the path
	if err != nil {
		return fmt.Errorf("creating key file: %w", err)
	}
	if err := errors.Join(pem.Encode(f, &pem.Block{Type: kind, Bytes: der}), f.Close()); err != nil {
		return fmt.Errorf("writing key file %q: %w", path, err)
	}
	return nil
}
