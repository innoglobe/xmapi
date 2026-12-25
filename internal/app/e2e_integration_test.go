//go:build integration

package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/innoglobe/xmapi/internal/auth"
	"github.com/innoglobe/xmapi/internal/config"
	"github.com/innoglobe/xmapi/internal/postgres"
	"github.com/innoglobe/xmapi/internal/telemetry"
	"github.com/innoglobe/xmapi/internal/testenv"
)

const companyTopic = "xm.companies.v1"

// The servers of the end-to-end test.
var (
	postgresServer *testenv.Postgres //nolint:gochecknoglobals // TestMain has no other way to pass it on
	kafkaServer    *testenv.Kafka    //nolint:gochecknoglobals // see above
)

func TestMain(m *testing.M) {
	os.Exit(runWithServers(m))
}

func runWithServers(m *testing.M) int {
	ctx := context.Background()
	var databaseErr, brokerErr error
	var starting sync.WaitGroup
	starting.Go(func() {
		postgresServer, databaseErr = testenv.StartPostgres(ctx, func(ctx context.Context, cfg config.Database) error {
			return postgres.Migrate(ctx, cfg, slog.New(slog.DiscardHandler))
		})
	})
	starting.Go(func() {
		if kafkaServer, brokerErr = testenv.StartKafka(ctx); brokerErr == nil {
			brokerErr = kafkaServer.CreateTopic(ctx, companyTopic)
		}
	})
	starting.Wait()
	if postgresServer != nil {
		defer postgresServer.Stop()
	}
	if kafkaServer != nil {
		defer kafkaServer.Stop()
	}
	if err := errors.Join(databaseErr, brokerErr); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return m.Run()
}

// The whole service, seen only from outside: a user with a token creates,
// changes and deletes a company, and a consumer reads what happened.
func TestEndToEnd(t *testing.T) {
	t.Parallel()
	const (
		user    = "alice"
		traceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	)
	cfg := testConfig(t)
	cfg.Database = postgresServer.NewDatabase(t)
	cfg.Kafka.Brokers, cfg.Kafka.Topic = []string{kafkaServer.Addr}, companyTopic
	cfg.Relay.PollInterval = 20 * time.Millisecond

	privateKey := filepath.Join(filepath.Dir(cfg.Auth.PublicKeyFile), "private.pem")
	token, err := auth.Mint(cfg.Auth, privateKey, user, "companies:write", time.Minute)
	if err != nil {
		t.Fatal(err)
	}

	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	done := make(chan error, 1)
	logs := &syncBuffer{}
	go func() { done <- Serve(ctx, cfg, everything, "v1", telemetry.NewLogger(logs, slog.LevelInfo)) }()
	apiAddr, adminAddr := waitForAddrs(t, logs)
	waitForStatus(t, "http://"+adminAddr+"/readyz", http.StatusOK)

	// send returns the Location header of the response.
	send := func(method, path, contentType, body string, wantStatus int) string {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, "http://"+apiAddr+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Traceparent", "00-"+traceID+"-00f067aa0ba902b7-01")
		if contentType != "" {
			req.Header.Set("Content-Type", contentType)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		// Without reading all of it, the client may open a second connection and
		// never use it. The shutdown would wait 5 seconds for a request on it.
		content, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != wantStatus {
			t.Fatalf("%s %s = %d, want %d: %s", method, path, resp.StatusCode, wantStatus, content)
		}
		return resp.Header.Get("Location")
	}
	before := kafkaServer.Count(t, companyTopic)
	path := send(http.MethodPost, "/v1/companies", "application/json",
		`{"name":"Acme","employees":1,"registered":true,"type":"NonProfit"}`, http.StatusCreated)
	send(http.MethodPatch, path, "application/merge-patch+json", `{"employees":2}`, http.StatusOK)
	send(http.MethodDelete, path, "", "", http.StatusNoContent)

	id := strings.TrimPrefix(path, "/v1/companies/")
	want := []string{"com.xm.company.created", "com.xm.company.updated", "com.xm.company.deleted"}
	n := 0
	kafkaServer.Read(t, companyTopic, func(r *kgo.Record) bool {
		var event struct {
			Type, Subject, Actor string
			Data                 struct{ Version int }
		}
		if err := json.Unmarshal(r.Value, &event); err != nil {
			t.Fatal(err)
		}
		if event.Subject != id {
			return false // from an earlier run with -count
		}
		if event.Type != want[n] || event.Data.Version != n+1 || event.Actor != user || string(r.Key) != id {
			t.Errorf("event %d: %s, version %d, by %q, key %s; want %s, version %d, by %q, key %s",
				n, event.Type, event.Data.Version, event.Actor, r.Key, want[n], n+1, user, id)
		}
		if got := traceOf(r); got != traceID {
			t.Errorf("event %d: trace %q, want the trace of the requests, %q", n, got, traceID)
		}
		n++
		return n == len(want)
	})

	stop()
	if err := receive(t, done, "the shutdown"); err != nil {
		t.Errorf("Serve = %v, want nil", err)
	}
	if got := kafkaServer.Count(t, companyTopic) - before; got != len(want) {
		t.Errorf("Kafka got %d events, want %d", got, len(want))
	}
	pending := testenv.QueryInt(t, testenv.Connect(t, cfg.Database),
		"SELECT count(*) FROM outbox WHERE published_at IS NULL")
	if pending != 0 {
		t.Errorf("%d events are still in the outbox, want none", pending)
	}
}

// traceOf returns the trace ID that a consumer finds in a record.
func traceOf(r *kgo.Record) string {
	for _, h := range r.Headers {
		if h.Key == "traceparent" {
			if fields := strings.Split(string(h.Value), "-"); len(fields) == 4 {
				return fields[1]
			}
		}
	}
	return ""
}
