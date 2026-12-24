package auth

import (
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/innoglobe/xmapi/internal/config"
)

// keyFiles returns two paths in a directory that does not exist yet.
func keyFiles(t *testing.T) (private, public string) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "dev")
	return filepath.Join(dir, "private.pem"), filepath.Join(dir, "public.pem")
}

func read(t *testing.T, path string) string {
	t.Helper()
	content, err := os.ReadFile(path) //nolint:gosec // a file of the test
	if err != nil {
		t.Fatal(err)
	}
	return string(content)
}

func TestEnsureKeys(t *testing.T) {
	t.Parallel()
	private, public := keyFiles(t)
	if err := EnsureKeys(private, public); err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string]fs.FileMode{private: 0o600, public: 0o644} {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if got := info.Mode().Perm(); got != want {
			t.Errorf("%s has mode %o, want %o", filepath.Base(path), got, want)
		}
	}

	wantPrivate, wantPublic := read(t, private), read(t, public)
	check := func(when string) {
		t.Helper()
		if err := EnsureKeys(private, public); err != nil {
			t.Fatalf("%s: %v", when, err)
		}
		if read(t, private) != wantPrivate || read(t, public) != wantPublic {
			t.Errorf("%s: the keys have changed", when)
		}
	}
	check("second run")
	if err := os.Remove(public); err != nil {
		t.Fatal(err)
	}
	check("without the public key")
}

func TestEnsureKeysNeverReplacesAKey(t *testing.T) {
	t.Parallel()
	private, public := keyFiles(t)
	otherPrivate, otherPublic := keyFiles(t)
	for _, err := range []error{EnsureKeys(private, public), EnsureKeys(otherPrivate, otherPublic)} {
		if err != nil {
			t.Fatal(err)
		}
	}
	before := read(t, public)

	if err := EnsureKeys(otherPrivate, public); err == nil || !strings.Contains(err.Error(), "does not belong") {
		t.Errorf("keys of two pairs: error = %v", err)
	}
	if err := os.Remove(private); err != nil {
		t.Fatal(err)
	}
	if err := EnsureKeys(private, public); err == nil || !strings.Contains(err.Error(), "but not its private key") {
		t.Errorf("only a public key: error = %v", err)
	}
	if _, err := os.Stat(private); err == nil {
		t.Error("a private key was created")
	}
	// Two commands at the same time can both find no file.
	if err := writeKey(public, "PUBLIC KEY", []byte("other"), 0o600); err == nil {
		t.Error("a file was replaced")
	}
	if read(t, public) != before {
		t.Error("the public key has changed")
	}
}

func TestMint(t *testing.T) {
	t.Parallel()
	private, public := keyFiles(t)
	if err := EnsureKeys(private, public); err != nil {
		t.Fatal(err)
	}
	cfg := config.Auth{PublicKeyFile: public, Issuer: "xmapi-dev", Audience: "xmapi"}
	v, err := NewVerifier(cfg)
	if err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		token, err := Mint(cfg, private, "me", "one two", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Minute + leeway - time.Second)
		got, err := v.Verify(token)
		if err != nil || got.Subject != "me" || !slices.Equal(got.Scopes, []string{"one", "two"}) {
			t.Errorf("caller = %+v, error = %v", got, err)
		}
		time.Sleep(time.Second)
		if _, err := v.Verify(token); err == nil {
			t.Error("the token is still valid")
		}
	})
	if _, err := Mint(cfg, private+".none", "me", "", time.Minute); err == nil {
		t.Error("made a token without a key")
	}
}
