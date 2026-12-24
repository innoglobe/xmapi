package main

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"

	"github.com/innoglobe/xmapi/internal/auth"
	"github.com/innoglobe/xmapi/internal/config"
)

func TestTokenCommands(t *testing.T) {
	t.Parallel()
	private, public := filepath.Join(t.TempDir(), "private.pem"), filepath.Join(t.TempDir(), "public.pem")
	environ := []string{"XMAPI_AUTH__PUBLIC_KEY_FILE=" + public, "XMAPI_AUTH__ISSUER=me", "XMAPI_AUTH__AUDIENCE=you"}
	token := func(args ...string) string {
		t.Helper()
		var stdout, stderr bytes.Buffer
		args = append([]string{"token"}, append(args, configFlag, "--private-key="+private)...)
		if got := run(t.Context(), args, environ, &stdout, &stderr); got != 0 {
			t.Fatalf("%v: exit code = %d; stderr: %s", args, got, &stderr)
		}
		return stdout.String()
	}

	if got := token("keys"); got != "" {
		t.Errorf("token keys prints %q", got)
	}
	v, err := auth.NewVerifier(config.Auth{PublicKeyFile: public, Issuer: "me", Audience: "you"})
	if err != nil {
		t.Fatal(err)
	}
	line := token("mint")
	got, err := v.Verify(strings.TrimSuffix(line, "\n"))
	if err != nil || got.Subject != "dev-user" || !got.HasScope("companies:write") {
		t.Errorf("caller = %+v, error = %v", got, err)
	}
	got, err = v.Verify(strings.TrimSpace(token("mint", "--sub=jane", "--scope=")))
	if err != nil || got.Subject != "jane" || got.HasScope("companies:write") {
		t.Errorf("caller = %+v, error = %v", got, err)
	}
	if _, err = v.Verify(strings.TrimSpace(token("mint", "--ttl=-1m"))); err == nil {
		t.Error("the expired token is valid")
	}
}
