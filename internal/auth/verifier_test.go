package auth

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/innoglobe/xmapi/internal/config"
)

// issuer is an identity provider that signs whatever a test wants.
type issuer struct {
	key       *ecdsa.PrivateKey
	publicPEM []byte
	cfg       config.Auth
}

func newIssuer(t *testing.T, curve elliptic.Curve) issuer {
	t.Helper()
	key, err := ecdsa.GenerateKey(curve, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	publicPEM := pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der})
	path := filepath.Join(t.TempDir(), "public.pem")
	if err := os.WriteFile(path, publicPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	return issuer{key: key, publicPEM: publicPEM, cfg: config.Auth{PublicKeyFile: path, Issuer: "idp", Audience: "xmapi"}}
}

func sign(t *testing.T, method jwt.SigningMethod, key any, c jwt.MapClaims) string {
	t.Helper()
	token, err := jwt.NewWithClaims(method, c).SignedString(key)
	if err != nil {
		t.Fatal(err)
	}
	return token
}

func TestVerify(t *testing.T) {
	t.Parallel()
	idp, stranger := newIssuer(t, elliptic.P256()), newIssuer(t, elliptic.P256())
	otherCurve, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	v, err := NewVerifier(idp.cfg)
	if err != nil {
		t.Fatal(err)
	}

	// Every test changes one thing about a good token. nil removes the claim.
	in := func(d time.Duration) int64 { return time.Now().Add(d).Unix() }
	tests := []struct {
		name    string
		claim   string
		value   func() any
		method  jwt.SigningMethod // ES256 if nil
		key     any               // of the issuer if nil
		wantErr string            // empty if the token is good
	}{
		{name: "good"},
		{name: "several audiences", claim: "aud", value: func() any { return []string{"other", "xmapi"} }},

		{name: "expired within the tolerance", claim: "exp", value: func() any { return in(-29 * time.Second) }},
		{name: "expired", claim: "exp", value: func() any { return in(-30 * time.Second) }, wantErr: "token is expired"},
		{name: "never expires", claim: "exp", value: func() any { return nil }, wantErr: "exp claim is required"},
		{name: "starts within the tolerance", claim: "nbf", value: func() any { return in(30 * time.Second) }},
		{name: "starts later", claim: "nbf", value: func() any { return in(31 * time.Second) }, wantErr: "not valid yet"},

		{name: "other issuer", claim: "iss", value: func() any { return "evil" }, wantErr: "invalid issuer"},
		{name: "no issuer", claim: "iss", value: func() any { return nil }, wantErr: "iss claim is required"},
		{name: "for another service", claim: "aud", value: func() any { return "other" }, wantErr: "invalid audience"},
		{name: "for nobody", claim: "aud", value: func() any { return nil }, wantErr: "aud claim is required"},

		{name: "no subject", claim: "sub", value: func() any { return nil }, wantErr: "sub claim is required"},
		{name: "empty subject", claim: "sub", value: func() any { return "" }, wantErr: "sub claim is required"},
		{name: "longest subject", claim: "sub", value: func() any { return strings.Repeat("é", 255) }},
		{name: "subject too long", claim: "sub", value: func() any { return strings.Repeat("a", 256) }, wantErr: "too long"},
		{name: "line break in subject", claim: "sub", value: func() any { return "a\nb" }, wantErr: "control characters"},
		{name: "NUL in subject", claim: "sub", value: func() any { return "a\x00" }, wantErr: "control characters"},
		{name: "subject is a number", claim: "sub", value: func() any { return 5 }, wantErr: "malformed"},
		{name: "scope is a list", claim: "scope", value: func() any { return []string{"a"} }, wantErr: "malformed"},

		{name: "key of a stranger", key: stranger.key, wantErr: "signature is invalid"},
		{name: "not signed", method: jwt.SigningMethodNone, key: jwt.UnsafeAllowNoneSignatureType, wantErr: "none is invalid"},
		// The public key is public, so everybody could sign like this.
		{name: "public key as a password", method: jwt.SigningMethodHS256, key: idp.publicPEM, wantErr: "HS256 is invalid"},
		{name: "other algorithm", method: jwt.SigningMethodES384, key: otherCurve, wantErr: "ES384 is invalid"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) { // time stands still
				c := jwt.MapClaims{"iss": "idp", "aud": "xmapi", "sub": "user-1", "scope": "a b", "exp": in(time.Hour)}
				if tt.claim != "" {
					c[tt.claim] = tt.value()
					if c[tt.claim] == nil {
						delete(c, tt.claim)
					}
				}
				method, key := tt.method, tt.key
				if method == nil {
					method = jwt.SigningMethodES256
				}
				if key == nil {
					key = idp.key
				}
				token := sign(t, method, key, c)

				got, err := v.Verify(token)
				if tt.wantErr == "" {
					if err != nil {
						t.Fatal(err)
					}
					if got.Subject != c["sub"] || !slices.Equal(got.Scopes, []string{"a", "b"}) {
						t.Errorf("caller = %+v", got)
					}
					return
				}
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Errorf("error = %v, want one with %q", err, tt.wantErr)
				}
				if got.Subject != "" || got.Scopes != nil {
					t.Errorf("a bad token gave us the caller %+v", got)
				}
			})
		})
	}
}

// The names of claims are exact. A token must also not have one twice, because
// somebody else may have checked the other one.
func TestClaimNamesAreExact(t *testing.T) {
	t.Parallel()
	idp := newIssuer(t, elliptic.P256())
	v, err := NewVerifier(idp.cfg)
	if err != nil {
		t.Fatal(err)
	}
	exp := strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10)
	verify := func(header, payload string) (Caller, error) {
		encode := base64.RawURLEncoding.EncodeToString
		text := encode([]byte(header)) + "." + encode([]byte(payload))
		signature, err := jwt.SigningMethodES256.Sign(text, idp.key)
		if err != nil {
			t.Fatal(err)
		}
		return v.Verify(text + "." + encode(signature))
	}
	const header, good = `{"alg":"ES256"}`, `{"iss":"idp","aud":"xmapi","sub":"user-1","scope":"a"`
	if got, err := verify(header, good+`,"exp":`+exp+`}`); err != nil || !got.HasScope("a") {
		t.Fatalf("good token: %+v, %v", got, err)
	}
	if got, err := verify(header, good+`,"SCOPE":"b","Sub":"admin","exp":`+exp+`}`); err != nil || got.HasScope("b") || got.Subject != "user-1" {
		t.Errorf("claims in capital letters: %+v, %v; want them to be ignored", got, err)
	}
	if got, err := verify(header, good+`,"sub":"admin","exp":`+exp+`}`); err == nil {
		t.Errorf("a token with two subjects was accepted: %+v", got)
	}
	// RFC 7515: who does not know what crit asks for must refuse the token.
	if got, err := verify(`{"alg":"ES256","crit":["x"],"x":1}`, good+`,"exp":`+exp+`}`); err == nil {
		t.Errorf("a token with a critical extension was accepted: %+v", got)
	}
}

// Errors go to the log, and a token in the log could be used by its readers.
func TestVerifyErrorsDoNotContainTheToken(t *testing.T) {
	t.Parallel()
	idp := newIssuer(t, elliptic.P256())
	v, err := NewVerifier(idp.cfg)
	if err != nil {
		t.Fatal(err)
	}
	good := sign(t, jwt.SigningMethodES256, idp.key, jwt.MapClaims{
		"iss": "idp", "aud": "xmapi", "sub": "user-1", "exp": time.Now().Add(time.Hour).Unix(),
	})
	header, rest, _ := strings.Cut(good, ".")
	payload, signature, _ := strings.Cut(rest, ".")
	for _, token := range []string{
		"", "secret", "sec!ret.sec!ret.sec!ret", header, header + "." + payload,
		header + "." + payload + ".", header + "." + payload + "." + signature[1:], good + ".more", good + "\n",
		payload + "." + payload + "." + signature, // the header is JSON, but has no algorithm
		header + "." + header + "." + signature,
	} {
		_, err := v.Verify(token)
		if err == nil {
			t.Errorf("token %q was accepted", token)
			continue
		}
		for part := range strings.SplitSeq(token, ".") {
			if len(part) > 5 && strings.Contains(err.Error(), part) {
				t.Errorf("error %q contains a part of the token", err)
			}
		}
	}
}

func TestHasScope(t *testing.T) {
	t.Parallel()
	const want = "companies:write"
	for scope, ok := range map[string]bool{
		"companies:write":               true,
		"openid companies:write":        true,
		"companies:write openid":        true,
		"openid  companies:write email": true, // two spaces
		"":                              false,
		"companies":                     false,
		"companies:writer":              false,
		"my-companies:write":            false,
		"COMPANIES:WRITE":               false,
		"companies:write,openid":        false,
	} {
		if got := (Caller{Scopes: strings.Split(scope, " ")}).HasScope(want); got != ok {
			t.Errorf("scope %q: %t, want %t", scope, got, ok)
		}
	}
}

func TestNewVerifierRejects(t *testing.T) {
	t.Parallel()
	write := func(content []byte) string {
		path := filepath.Join(t.TempDir(), "key.pem")
		if err := os.WriteFile(path, content, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	der, err := x509.MarshalPKCS8PrivateKey(newIssuer(t, elliptic.P256()).key)
	if err != nil {
		t.Fatal(err)
	}
	for name, tt := range map[string]struct{ path, want string }{
		"missing file": {filepath.Join(t.TempDir(), "none.pem"), "reading public key"},
		"no key":       {write([]byte("hello")), "key.pem"},
		"private key":  {write(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})), "key.pem"},
		"other curve":  {write(newIssuer(t, elliptic.P384()).publicPEM), "ES256 needs P-256"},
	} {
		if _, err := NewVerifier(config.Auth{PublicKeyFile: tt.path}); err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: error = %v, want one with %q", name, err, tt.want)
		}
	}
}
