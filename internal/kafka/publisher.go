// Package kafka publishes the events of the outbox to Kafka.
package kafka

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/scram"
	"github.com/twmb/franz-go/plugin/kotel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/innoglobe/xmapi/internal/cloudevent"
	"github.com/innoglobe/xmapi/internal/config"
	"github.com/innoglobe/xmapi/internal/outbox"
)

// Publisher is the outbox.Publisher for Kafka.
type Publisher struct {
	client     *kgo.Client
	timeout    time.Duration
	propagator propagation.TextMapPropagator
}

var _ outbox.Publisher = (*Publisher)(nil)

// NewPublisher creates the Kafka client. It does not connect yet, so it
// succeeds even if Kafka is down. The caller must close the publisher.
func NewPublisher(
	cfg config.Kafka, tp trace.TracerProvider, propagator propagation.TextMapPropagator, logger *slog.Logger,
) (*Publisher, error) {
	// By default the client waits for the confirmation of all replicas, and its
	// own retries neither repeat nor reorder messages.
	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ClientID("xmapi"),
		kgo.ProducerBatchCompression(kgo.ZstdCompression(), kgo.NoCompression()),
		// Without this, a message that was sent but not confirmed ignores every
		// time limit. The price is that the next try can send it twice.
		kgo.AllowIdempotentProduceCancellation(),
		kgo.WithHooks(kotel.NewTracer(kotel.TracerProvider(tp), kotel.TracerPropagator(propagator))),
		kgo.WithLogger(clientLogger{logger}),
	}
	if cfg.TLS {
		opts = append(opts, kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12}))
	}
	if cfg.SASLMechanism != "" {
		opts = append(opts, kgo.SASL(saslMechanism(cfg)))
	}
	client, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("creating kafka client: %w", err)
	}
	return &Publisher{client: client, timeout: cfg.ProduceTimeout, propagator: propagator}, nil
}

func saslMechanism(cfg config.Kafka) sasl.Mechanism {
	auth := scram.Auth{User: cfg.Username, Pass: cfg.Password}
	if cfg.SASLMechanism == "SCRAM-SHA-512" {
		return auth.AsSha512Mechanism()
	}
	return auth.AsSha256Mechanism()
}

// Close stops the client. It may be called more than once.
func (p *Publisher) Close() { p.client.Close() }

// Publish implements outbox.Publisher. The end of ctx also closes the client,
// so it must mean that the service is stopping: only that ends a call at once
// while Kafka does not answer.
func (p *Publisher) Publish(ctx context.Context, msgs []outbox.Message) []error {
	defer context.AfterFunc(ctx, p.client.Close)()
	sendCtx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()

	records := make([]*kgo.Record, len(msgs))
	position := make(map[*kgo.Record]int, len(msgs))
	for i, m := range msgs {
		records[i] = p.record(ctx, m)
		position[records[i]] = i
	}
	errs := make([]error, len(msgs))
	var replaced []string
	// The results come in the order in which the partitions were confirmed.
	for _, result := range p.client.ProduceSync(sendCtx, records...) {
		errs[position[result.Record]] = result.Err
		if topic := result.Record.Topic; errors.Is(result.Err, kerr.UnknownTopicID) && !slices.Contains(replaced, topic) {
			replaced = append(replaced, topic)
		}
	}
	// Somebody has deleted these topics, and maybe created them again. The client
	// would look for the old ones for ever, so it must forget them.
	p.client.PurgeTopicsFromProducing(replaced...)
	return errs
}

func (p *Publisher) record(ctx context.Context, m outbox.Message) *kgo.Record {
	return &kgo.Record{
		Topic:   m.Topic,
		Key:     []byte(m.Key), // the same key always goes to the same partition
		Value:   m.Payload,
		Headers: []kgo.RecordHeader{{Key: "content-type", Value: []byte(cloudevent.ContentType)}},
		// The span of the sending becomes a child of the request that made the
		// change, and its trace continues in the headers.
		Context: p.propagator.Extract(ctx, propagation.MapCarrier{
			"traceparent": m.TraceParent, "tracestate": m.TraceState,
		}),
	}
}

// clientLogger writes the warnings of the Kafka client to our log. They say why
// a connection fails, which the error of a message often does not.
type clientLogger struct{ logger *slog.Logger }

func (l clientLogger) Level() kgo.LogLevel { return kgo.LogLevelWarn }

func (l clientLogger) Log(level kgo.LogLevel, msg string, keyvals ...any) {
	slogLevel := slog.LevelWarn
	if level == kgo.LogLevelError {
		slogLevel = slog.LevelError
	}
	attrs := make([]slog.Attr, 0, len(keyvals)/2)
	for i := 0; i+1 < len(keyvals); i += 2 {
		attrs = append(attrs, slog.Any(fmt.Sprint(keyvals[i]), keyvals[i+1]))
	}
	l.logger.LogAttrs(context.Background(), slogLevel, "kafka client: "+msg, attrs...)
}
