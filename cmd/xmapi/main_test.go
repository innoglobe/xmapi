package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/innoglobe/xmapi/internal/auth"
)

const configFlag = "--config=../../config.yaml"

func TestRun(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		args       []string
		environ    []string
		wantCode   int
		wantStdout string
		wantStderr string
	}{
		{name: "no command", wantCode: 2, wantStderr: "Usage: xmapi"},
		{name: "unknown command", args: []string{"nope"}, wantCode: 2, wantStderr: `unknown command "nope"`},
		{name: "help", args: []string{"help"}, wantCode: 0, wantStdout: "Usage: xmapi"},
		{name: "unknown flag", args: []string{"serve", "--nope"}, wantCode: 2, wantStderr: "nope"},
		{name: "extra argument", args: []string{"serve", "now"}, wantCode: 2, wantStderr: `unexpected argument "now"`},
		{name: "flag of another command", args: []string{"relay", "--with-relay"}, wantCode: 2, wantStderr: "with-relay"},
		{
			name: "relay", args: []string{"relay", configFlag},
			environ: []string{"XMAPI_KAFKA__BROKERS=nope"}, wantCode: 1, wantStderr: "xmapi relay: ",
		},
		{name: "half a command", args: []string{"migrate"}, wantCode: 2, wantStderr: `unknown command "migrate"`},
		{name: "wrong second word", args: []string{"token", "nope"}, wantCode: 2, wantStderr: `unknown command "token nope"`},
		{
			name: "migrate without a database", args: []string{"migrate", "up", configFlag},
			environ:  []string{"XMAPI_DATABASE__HOST=127.0.0.1", "XMAPI_DATABASE__PORT=1"},
			wantCode: 1, wantStderr: "xmapi migrate up: applying migrations",
		},
		{name: "missing config", args: []string{"serve", "--config=none.yaml"}, wantCode: 1, wantStderr: "none.yaml"},
		{
			name: "invalid config", args: []string{"serve", configFlag},
			environ: []string{"XMAPI_HTTP__ADDR=nope"}, wantCode: 1, wantStderr: "http.addr",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var stdout, stderr bytes.Buffer
			if got := run(t.Context(), tt.args, tt.environ, &stdout, &stderr); got != tt.wantCode {
				t.Errorf("exit code = %d, want %d", got, tt.wantCode)
			}
			if !strings.Contains(stdout.String(), tt.wantStdout) {
				t.Errorf("stdout = %q, want it to contain %q", stdout.String(), tt.wantStdout)
			}
			if !strings.Contains(stderr.String(), tt.wantStderr) {
				t.Errorf("stderr = %q, want it to contain %q", stderr.String(), tt.wantStderr)
			}
		})
	}
}

func TestPartsOfTheService(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	publicKey := filepath.Join(dir, "public.pem")
	if err := auth.EnsureKeys(filepath.Join(dir, "private.pem"), publicKey); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		args       []string
		api, relay bool
	}{
		{args: []string{"serve"}, api: true},
		{args: []string{"serve", "--with-relay"}, api: true, relay: true},
		{args: []string{"relay"}, relay: true},
	}
	for _, tt := range tests {
		t.Run(strings.Join(tt.args, " "), func(t *testing.T) {
			t.Parallel()
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			stdout, stderr := stopAfterStart{stop: stop}, bytes.Buffer{}
			environ := []string{
				"XMAPI_HTTP__ADDR=127.0.0.1:0", "XMAPI_ADMIN__ADDR=127.0.0.1:0",
				"XMAPI_AUTH__PUBLIC_KEY_FILE=" + publicKey,
				"XMAPI_DATABASE__PORT=1", "XMAPI_KAFKA__BROKERS=127.0.0.1:1",
				"XMAPI_TELEMETRY__OTLP_ENDPOINT=", "XMAPI_SHUTDOWN__DRAIN_DELAY=0s",
			}
			if got := run(ctx, append(tt.args, configFlag), environ, &stdout, &stderr); got != 0 {
				t.Fatalf("exit code = %d, want 0; stderr: %s", got, &stderr)
			}
			var started struct {
				APIAddr string `json:"api_addr"`
				Relay   bool   `json:"relay"`
			}
			if err := json.Unmarshal(stdout.line, &started); err != nil {
				t.Fatal(err)
			}
			if api := started.APIAddr != ""; api != tt.api || started.Relay != tt.relay {
				t.Errorf("api = %t, relay = %t; want %t, %t", api, started.Relay, tt.api, tt.relay)
			}
		})
	}
}

// stopAfterStart is a log that stops the service when it has started.
type stopAfterStart struct {
	stop context.CancelFunc
	line []byte // the message about the start
}

func (s *stopAfterStart) Write(p []byte) (int, error) {
	if bytes.Contains(p, []byte(`"msg":"starting"`)) {
		s.line = bytes.Clone(p)
		s.stop()
	}
	return len(p), nil
}

func TestHealthcheck(t *testing.T) {
	t.Parallel()
	status := http.StatusOK
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/healthz" {
			t.Errorf("path = %q, want /healthz", r.URL.Path)
		}
		w.WriteHeader(status)
	}))
	addr := srv.Listener.Addr().String()
	check := func(ctx context.Context, addr string) int {
		var out bytes.Buffer
		return run(ctx, []string{"healthcheck", configFlag}, []string{"XMAPI_ADMIN__ADDR=" + addr}, &out, &out)
	}

	if got := check(t.Context(), addr); got != 0 {
		t.Errorf("healthy: exit code = %d, want 0", got)
	}
	_, port, _ := strings.Cut(addr, ":")
	if got := check(t.Context(), ":"+port); got != 0 {
		t.Errorf("address without host: exit code = %d, want 0", got)
	}
	status = http.StatusInternalServerError
	if got := check(t.Context(), addr); got != 1 {
		t.Errorf("unhealthy: exit code = %d, want 1", got)
	}
	srv.Close()
	if got := check(t.Context(), addr); got != 1 {
		t.Errorf("not running: exit code = %d, want 1", got)
	}
}
