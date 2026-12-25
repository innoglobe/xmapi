package kafka

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl"
	"go.opentelemetry.io/otel/propagation"
	nooptrace "go.opentelemetry.io/otel/trace/noop"

	"github.com/innoglobe/xmapi/internal/config"
	"github.com/innoglobe/xmapi/internal/outbox"
)

// unreachable is a broker that nobody runs.
func unreachable() config.Kafka {
	return config.Kafka{Brokers: []string{"127.0.0.1:1"}, ProduceTimeout: 200 * time.Millisecond}
}

func newPublisher(t *testing.T, cfg config.Kafka, logger *slog.Logger) *Publisher {
	t.Helper()
	p, err := NewPublisher(cfg, nooptrace.NewTracerProvider(), propagation.TraceContext{}, logger)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p
}

func TestPublishWithoutBroker(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	p := newPublisher(t, unreachable(), slog.New(slog.NewTextHandler(&logs, nil)))
	msgs := []outbox.Message{{ID: 1, Topic: "t", Key: "a"}, {ID: 2, Topic: "t", Key: "b"}}
	errs := p.Publish(t.Context(), msgs)
	if len(errs) != 2 || !errors.Is(errs[0], context.DeadlineExceeded) || !errors.Is(errs[1], context.DeadlineExceeded) {
		t.Errorf("Publish = %v, want two timeouts", errs)
	}
	p.Close() // also makes it safe to read the log
	if !strings.Contains(logs.String(), "connection refused") {
		t.Errorf("the log does not say why:\n%s", &logs)
	}
}

func TestPublishEndsWithTheContext(t *testing.T) {
	t.Parallel()
	cfg := unreachable()
	cfg.ProduceTimeout = time.Hour
	p := newPublisher(t, cfg, slog.New(slog.DiscardHandler))
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	errs := p.Publish(ctx, []outbox.Message{{ID: 1, Topic: "t", Key: "a"}})
	if errs[0] == nil {
		t.Error("Publish succeeded without a broker")
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("Publish took %v after its context had ended", took)
	}
}

// An event may be marked as sent only if all replicas have it. The client's own
// retries must neither repeat nor reorder events. These are the defaults of the
// client, and nothing here may change them.
func TestDeliverySettings(t *testing.T) {
	t.Parallel()
	client := newPublisher(t, unreachable(), slog.New(slog.DiscardHandler)).client
	if got := client.OptValue(kgo.RequiredAcks); got != kgo.AllISRAcks() {
		t.Errorf("acks = %v, want all replicas", got)
	}
	if disabled := client.OptValue(kgo.DisableIdempotentWrite); disabled != false {
		t.Errorf("idempotent writes are disabled: %v", disabled)
	}
}

// There is no test against a broker with TLS or a login. This one checks that
// the settings reach the client.
func TestSecuritySettings(t *testing.T) {
	t.Parallel()
	for _, mechanism := range []string{"", "SCRAM-SHA-256", "SCRAM-SHA-512"} {
		cfg := unreachable()
		cfg.TLS, cfg.SASLMechanism, cfg.Username, cfg.Password = mechanism != "", mechanism, "relay", "hunter2"
		client := newPublisher(t, cfg, slog.New(slog.DiscardHandler)).client

		var got string
		if sasls, _ := client.OptValue(kgo.SASL).([]sasl.Mechanism); len(sasls) > 0 {
			got = sasls[0].Name()
		}
		if got != mechanism {
			t.Errorf("mechanism = %q, want %q", got, mechanism)
		}
		if tlsConfig, _ := client.OptValue(kgo.DialTLSConfig).(*tls.Config); (tlsConfig != nil) != cfg.TLS {
			t.Errorf("mechanism %q: TLS config = %v, want TLS: %t", mechanism, tlsConfig, cfg.TLS)
		}
	}
}

func TestNewPublisherRejectsBadBrokers(t *testing.T) {
	t.Parallel()
	_, err := NewPublisher(config.Kafka{Brokers: []string{"host:port"}}, nooptrace.NewTracerProvider(),
		propagation.TraceContext{}, slog.New(slog.DiscardHandler))
	if err == nil || !strings.Contains(err.Error(), "kafka") {
		t.Errorf("NewPublisher = %v, want an error about kafka", err)
	}
}
