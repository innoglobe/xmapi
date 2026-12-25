package config

import (
	"errors"
	"io/fs"
	"log/slog"
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// defaultFile is the config file we ship, so the tests also prove it is valid.
const defaultFile = "../../config.yaml"

func TestLoadDefaultFile(t *testing.T) {
	t.Parallel()
	got, err := Load(defaultFile, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := Config{
		HTTP: HTTP{
			Addr:              ":8080",
			ReadHeaderTimeout: 5 * time.Second,
			ReadTimeout:       10 * time.Second,
			WriteTimeout:      15 * time.Second,
			IdleTimeout:       time.Minute,
			MaxHeaderBytes:    16 << 10,
			MaxInFlight:       500,
		},
		Admin:     Admin{Addr: ":9090"},
		Auth:      Auth{PublicKeyFile: "dev/public.pem", Issuer: "xmapi-dev", Audience: "xmapi"},
		RateLimit: RateLimit{IPRate: 100, IPBurst: 200, SubjectRate: 50, SubjectBurst: 100, MaxKeys: 10_000, TrustedProxies: []netip.Prefix{}},
		Database: Database{
			Host:                     "localhost",
			Port:                     5432,
			Name:                     "xmapi",
			User:                     "xmapi",
			SSLMode:                  "disable",
			MaxConns:                 20,
			AcquireTimeout:           500 * time.Millisecond,
			LockTimeout:              time.Second,
			StatementTimeout:         3 * time.Second,
			IdleInTransactionTimeout: 10 * time.Second,
		},
		Kafka: Kafka{Brokers: []string{"localhost:9092"}, Topic: "xm.companies.v1", ProduceTimeout: 10 * time.Second},
		Relay: Relay{BatchSize: 100, PollInterval: 500 * time.Millisecond, Retention: 7 * 24 * time.Hour},
		Shutdown: Shutdown{
			DrainDelay: 5 * time.Second, HTTPTimeout: 10 * time.Second,
			RelayTimeout: 5 * time.Second, TelemetryTimeout: 2 * time.Second,
		},
		Log: Log{Level: slog.LevelInfo},
		Telemetry: Telemetry{
			Environment:  "local",
			OTLPEndpoint: "localhost:4317",
			OTLPInsecure: true,
			SampleRatio:  1,
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("config =\n%+v, want\n%+v", got, want)
	}
}

func TestLoadEnvOverrides(t *testing.T) {
	t.Parallel()
	got, err := Load(defaultFile, []string{
		"XMAPI_HTTP__ADDR=127.0.0.1:18080",
		"XMAPI_HTTP__MAX_HEADER_BYTES=1024",
		"XMAPI_RATE_LIMIT__TRUSTED_PROXIES=10.0.0.0/8,fd00::/8",
		"XMAPI_DATABASE__PASSWORD=12345",
		"XMAPI_DATABASE__MAX_CONNS=5",
		"XMAPI_KAFKA__BROKERS=one:9092,two:9092",
		"XMAPI_KAFKA__TOPIC=test_xm-companies.v1",
		"XMAPI_KAFKA__TLS=true",
		"XMAPI_KAFKA__SASL_MECHANISM=SCRAM-SHA-512",
		"XMAPI_KAFKA__USERNAME=relay",
		"XMAPI_KAFKA__PASSWORD=hunter2",
		"XMAPI_RELAY__BATCH_SIZE=10",
		"XMAPI_SHUTDOWN__DRAIN_DELAY=0s",
		"XMAPI_LOG__LEVEL=debug",
		"XMAPI_TELEMETRY__OTLP_ENDPOINT=",
		"XMAPI_TELEMETRY__OTLP_INSECURE=false",
		"XMAPI_TELEMETRY__SAMPLE_RATIO=0.25",
		"UNRELATED=ignored",
	})
	if err != nil {
		t.Fatal(err)
	}
	want, err := Load(defaultFile, nil)
	if err != nil {
		t.Fatal(err)
	}
	want.HTTP.Addr = "127.0.0.1:18080"
	want.HTTP.MaxHeaderBytes = 1024
	want.RateLimit.TrustedProxies = []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8"), netip.MustParsePrefix("fd00::/8")}
	want.Database.Password = "12345"
	want.Database.MaxConns = 5
	want.Kafka = Kafka{
		Brokers: []string{"one:9092", "two:9092"}, Topic: "test_xm-companies.v1", ProduceTimeout: 10 * time.Second, TLS: true,
		SASLMechanism: "SCRAM-SHA-512", Username: "relay", Password: "hunter2",
	}
	want.Relay.BatchSize = 10
	want.Shutdown.DrainDelay = 0
	want.Log.Level = slog.LevelDebug
	want.Telemetry.OTLPEndpoint = ""
	want.Telemetry.OTLPInsecure = false
	want.Telemetry.SampleRatio = 0.25
	if !reflect.DeepEqual(got, want) {
		t.Errorf("config =\n%+v, want\n%+v", got, want)
	}
}

func TestLoadRejects(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		env  []string
		want []string // every string must appear in the error
	}{
		{"unknown section", []string{"XMAPI_BOGUS=1"}, []string{"bogus"}},
		{"unknown nested key", []string{"XMAPI_HTTP__ADRR=:1"}, []string{"adrr"}},
		{"bad duration", []string{"XMAPI_HTTP__READ_TIMEOUT=soon"}, []string{"http.read_timeout"}},
		{"bad level", []string{"XMAPI_LOG__LEVEL=loud"}, []string{"level", "loud"}},
		{"bad bool", []string{"XMAPI_TELEMETRY__OTLP_INSECURE=maybe"}, []string{"otlp_insecure"}},
		{"address without port", []string{"XMAPI_HTTP__ADDR=localhost"}, []string{"http.addr"}},
		{"port out of range", []string{"XMAPI_ADMIN__ADDR=:70000"}, []string{"admin.addr"}},
		{"endpoint with scheme", []string{"XMAPI_TELEMETRY__OTLP_ENDPOINT=http://host:4317"}, []string{"telemetry.otlp_endpoint"}},
		{
			"tokens of anybody",
			[]string{"XMAPI_AUTH__PUBLIC_KEY_FILE=", "XMAPI_AUTH__ISSUER=", "XMAPI_AUTH__AUDIENCE="},
			[]string{"auth.public_key_file", "auth.issuer", "auth.audience"},
		},
		{
			"no requests at all",
			[]string{
				"XMAPI_HTTP__MAX_IN_FLIGHT=0",
				"XMAPI_RATE_LIMIT__IP_RATE=0", "XMAPI_RATE_LIMIT__IP_BURST=0", "XMAPI_RATE_LIMIT__SUBJECT_RATE=0",
				"XMAPI_RATE_LIMIT__SUBJECT_BURST=0", "XMAPI_RATE_LIMIT__MAX_KEYS=0",
			},
			[]string{
				"http.max_in_flight", "rate_limit.ip_rate", "rate_limit.ip_burst", "rate_limit.subject_rate", "rate_limit.subject_burst",
				"rate_limit.max_keys",
			},
		},
		{"proxy without a network", []string{"XMAPI_RATE_LIMIT__TRUSTED_PROXIES=10.0.0.1"}, []string{"rate_limit.trusted_proxies"}},
		{"one bad proxy", []string{"XMAPI_RATE_LIMIT__TRUSTED_PROXIES=10.0.0.0/8,"}, []string{"rate_limit.trusted_proxies"}},
		{"no database host", []string{"XMAPI_DATABASE__HOST="}, []string{"database.host"}},
		{"database port 0", []string{"XMAPI_DATABASE__PORT=0"}, []string{"database.port"}},
		{"sslmode that may skip TLS", []string{"XMAPI_DATABASE__SSLMODE=prefer"}, []string{"database.sslmode"}},
		{"no connections", []string{"XMAPI_DATABASE__MAX_CONNS=0"}, []string{"database.max_conns"}},
		{"too short for the server", []string{"XMAPI_DATABASE__LOCK_TIMEOUT=500us"}, []string{"database.lock_timeout"}},
		{"no kafka brokers", []string{"XMAPI_KAFKA__BROKERS="}, []string{"kafka.brokers"}},
		{"one bad broker", []string{"XMAPI_KAFKA__BROKERS=one:9092,two"}, []string{"kafka.brokers"}},
		{"no topic", []string{"XMAPI_KAFKA__TOPIC="}, []string{"kafka.topic"}},
		{"topic with a space", []string{"XMAPI_KAFKA__TOPIC=xm companies"}, []string{"kafka.topic"}},
		{"topic with only dots", []string{"XMAPI_KAFKA__TOPIC=.."}, []string{"kafka.topic"}},
		{"topic too long", []string{"XMAPI_KAFKA__TOPIC=" + strings.Repeat("x", 250)}, []string{"kafka.topic"}},
		{"unknown login", []string{"XMAPI_KAFKA__SASL_MECHANISM=PLAIN"}, []string{"kafka.sasl_mechanism"}},
		{
			"login without a user",
			[]string{"XMAPI_KAFKA__SASL_MECHANISM=SCRAM-SHA-256"},
			[]string{"kafka.username", "kafka.password"},
		},
		{"headers slower than the request", []string{"XMAPI_HTTP__READ_HEADER_TIMEOUT=11s"}, []string{"http.read_header_timeout"}},
		{"no time for the answer", []string{"XMAPI_HTTP__WRITE_TIMEOUT=14500ms"}, []string{"http.write_timeout", "14.5s"}},
		{
			"database slower than the server",
			[]string{"XMAPI_DATABASE__STATEMENT_TIMEOUT=60s"},
			[]string{"http.write_timeout", "shutdown.http_timeout"},
		},
		{"stop that cuts requests", []string{"XMAPI_SHUTDOWN__HTTP_TIMEOUT=4s"}, []string{"shutdown.http_timeout", "4.5s"}},
		{"empty batches", []string{"XMAPI_RELAY__BATCH_SIZE=0"}, []string{"relay.batch_size"}},
		{"negative drain delay", []string{"XMAPI_SHUTDOWN__DRAIN_DELAY=-1s"}, []string{"shutdown.drain_delay"}},
		{"time without a unit", []string{"XMAPI_RELAY__RETENTION=168"}, []string{"relay.retention", "unit"}},
		{"empty switch", []string{"XMAPI_KAFKA__TLS="}, []string{"kafka.tls"}},
		{"empty number", []string{"XMAPI_TELEMETRY__SAMPLE_RATIO="}, []string{"telemetry.sample_ratio"}},
		{"number that is too big", []string{"XMAPI_DATABASE__MAX_CONNS=5000000000"}, []string{"database.max_conns"}},
		{"space in a list", []string{"XMAPI_KAFKA__BROKERS=one:9092, two:9092"}, []string{"kafka.brokers"}},
		{"ratio above 1", []string{"XMAPI_TELEMETRY__SAMPLE_RATIO=1.5"}, []string{"telemetry.sample_ratio"}},
		{"ratio NaN", []string{"XMAPI_TELEMETRY__SAMPLE_RATIO=NaN"}, []string{"telemetry.sample_ratio"}},
		{
			"all invalid values together",
			[]string{"XMAPI_HTTP__ADDR=", "XMAPI_HTTP__IDLE_TIMEOUT=0s", "XMAPI_TELEMETRY__ENVIRONMENT="},
			[]string{"http.addr", "http.idle_timeout", "telemetry.environment"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := Load(defaultFile, tt.env)
			if err == nil {
				t.Fatal("Load succeeded, want an error")
			}
			for _, want := range tt.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not mention %q", err, want)
				}
			}
		})
	}
}

// changedFile returns the path of a copy of the default file in which the texts
// are replaced: old, new, old, new.
func changedFile(t *testing.T, oldnew ...string) string {
	t.Helper()
	content, err := os.ReadFile(defaultFile)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < len(oldnew); i += 2 {
		if !strings.Contains(string(content), oldnew[i]) {
			t.Fatalf("%s does not contain %q", defaultFile, oldnew[i])
		}
	}
	path := filepath.Join(t.TempDir(), "config.yaml")
	changed := strings.NewReplacer(oldnew...).Replace(string(content))
	if err := os.WriteFile(path, []byte(changed), 0o600); err != nil { //nolint:gosec // a temporary file
		t.Fatal(err)
	}
	return path
}

// YAML has its own types, so the file can be wrong in other ways than the
// environment.
func TestLoadRejectsFile(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name, old, new string
		want           string // must appear in the error
	}{
		{"time without a unit", "retention: 168h", "retention: 168", "relay.retention"},
		{"number that is too big", "max_conns: 20", "max_conns: 5000000000", "database.max_conns"},
		{"fraction", "max_conns: 20", "max_conns: 1.9", "database.max_conns"},
		{"switch instead of a number", "max_conns: 20", "max_conns: true", "database.max_conns"},
		{"number instead of a switch", "tls: false", "tls: 7", "kafka.tls"},
		{"number instead of a text", "issuer: xmapi-dev", "issuer: 7", "auth.issuer"},
		{"switch without a value", "tls: false", "tls:", "kafka.tls"},
		{"section without a value", "log:\n  level: info", "log:", "log: must have a value"},
		{"password of the database", "host: localhost", "host: localhost\n  password: x", "XMAPI_DATABASE__PASSWORD"},
		{"password of Kafka", "username: \"\"", "username: \"\"\n  password: x", "XMAPI_KAFKA__PASSWORD"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := Load(changedFile(t, tt.old, tt.new), nil)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("Load = %v, want an error about %s", err, tt.want)
			}
		})
	}
}

func TestLoadLists(t *testing.T) {
	t.Parallel()
	got, err := Load(changedFile(t,
		"trusted_proxies: []", `trusted_proxies: [10.0.0.0/8, "fd00::/8"]`,
		"brokers: [localhost:9092]", "brokers:\n    - one:9092\n    - two:9092",
	), nil)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"one:9092", "two:9092"}; !slices.Equal(got.Kafka.Brokers, want) {
		t.Errorf("brokers = %q, want %q", got.Kafka.Brokers, want)
	}
	want := []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8"), netip.MustParsePrefix("fd00::/8")}
	if !slices.Equal(got.RateLimit.TrustedProxies, want) {
		t.Errorf("proxies = %v, want %v", got.RateLimit.TrustedProxies, want)
	}
}

func TestLoadUnknownFileKey(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("bogus: 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(path, nil); err == nil || !strings.Contains(err.Error(), "bogus") {
		t.Errorf("error = %v, want it to mention the unknown key", err)
	}
}

func TestLoadMissingFile(t *testing.T) {
	t.Parallel()
	_, err := Load(filepath.Join(t.TempDir(), "none.yaml"), nil)
	if !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("error = %v, want fs.ErrNotExist", err)
	}
}
