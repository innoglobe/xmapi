package telemetry

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"testing"

	"go.opentelemetry.io/otel/trace"
)

func TestLoggerTraceIDs(t *testing.T) {
	t.Parallel()
	const (
		traceID = "4bf92f3577b34da6a3ce929d0e0e4736"
		spanID  = "00f067aa0ba902b7"
	)
	sc := trace.NewSpanContext(trace.SpanContextConfig{TraceID: mustTraceID(t, traceID), SpanID: mustSpanID(t, spanID)})
	outside := t.Context()
	inSpan := trace.ContextWithSpanContext(outside, sc)

	tests := []struct {
		name   string
		derive func(*slog.Logger) *slog.Logger
		group  string // where the IDs are expected; empty is the top level
	}{
		{"plain", func(l *slog.Logger) *slog.Logger { return l }, ""},
		{"with attributes", func(l *slog.Logger) *slog.Logger { return l.With(slog.String("k", "v")) }, ""},
		{"with group", func(l *slog.Logger) *slog.Logger { return l.WithGroup("g") }, "g"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var buf bytes.Buffer
			logger := tt.derive(NewLogger(&buf, slog.LevelInfo))

			logger.InfoContext(inSpan, "inside")
			got := decode(t, buf.Bytes())
			if tt.group != "" {
				got, _ = got[tt.group].(map[string]any)
			}
			if got["trace_id"] != traceID || got["span_id"] != spanID {
				t.Errorf("inside a span: trace_id = %v, span_id = %v", got["trace_id"], got["span_id"])
			}

			buf.Reset()
			logger.InfoContext(outside, "outside")
			if bytes.Contains(buf.Bytes(), []byte("trace_id")) {
				t.Errorf("outside a span: unexpected trace_id in %s", buf.Bytes())
			}
		})
	}
}

func TestLoggerLevel(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	NewLogger(&buf, slog.LevelWarn).InfoContext(t.Context(), "hidden")
	if buf.Len() != 0 {
		t.Errorf("info record logged at level warn: %s", buf.Bytes())
	}
}

func decode(t *testing.T, line []byte) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(line, &m); err != nil {
		t.Fatalf("log line %q is not JSON: %v", line, err)
	}
	return m
}

func mustTraceID(t *testing.T, s string) trace.TraceID {
	t.Helper()
	id, err := trace.TraceIDFromHex(s)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func mustSpanID(t *testing.T, s string) trace.SpanID {
	t.Helper()
	id, err := trace.SpanIDFromHex(s)
	if err != nil {
		t.Fatal(err)
	}
	return id
}
