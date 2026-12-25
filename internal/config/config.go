// Package config loads the service configuration from a YAML file and
// environment variables, and validates it.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/go-viper/mapstructure/v2"
	"github.com/knadh/koanf/parsers/yaml"
	"github.com/knadh/koanf/providers/env/v2"
	"github.com/knadh/koanf/providers/file"
	"github.com/knadh/koanf/v2"
)

const envPrefix = "XMAPI_"

// Config is the complete service configuration. The defaults live in
// config.yaml, not here, so there is one place to look them up.
type Config struct {
	HTTP      HTTP      `koanf:"http"`
	Admin     Admin     `koanf:"admin"`
	Auth      Auth      `koanf:"auth"`
	RateLimit RateLimit `koanf:"rate_limit"`
	Database  Database  `koanf:"database"`
	Kafka     Kafka     `koanf:"kafka"`
	Relay     Relay     `koanf:"relay"`
	Shutdown  Shutdown  `koanf:"shutdown"`
	Log       Log       `koanf:"log"`
	Telemetry Telemetry `koanf:"telemetry"`
}

// HTTP configures the public API server.
type HTTP struct {
	Addr              string        `koanf:"addr"`
	ReadHeaderTimeout time.Duration `koanf:"read_header_timeout"`
	ReadTimeout       time.Duration `koanf:"read_timeout"`
	WriteTimeout      time.Duration `koanf:"write_timeout"`
	IdleTimeout       time.Duration `koanf:"idle_timeout"`
	MaxHeaderBytes    int           `koanf:"max_header_bytes"`
	MaxInFlight       int           `koanf:"max_in_flight"`
}

// Admin configures the internal server for health checks and metrics.
type Admin struct {
	Addr string `koanf:"addr"`
}

// Auth says which tokens the API accepts.
type Auth struct {
	PublicKeyFile string `koanf:"public_key_file"` // PEM, P-256
	Issuer        string `koanf:"issuer"`
	Audience      string `koanf:"audience"`
}

// RateLimit bounds what a single client can send to one instance of the API. The
// rates are requests per second.
type RateLimit struct {
	IPRate         int            `koanf:"ip_rate"`
	IPBurst        int            `koanf:"ip_burst"`
	SubjectRate    int            `koanf:"subject_rate"`
	SubjectBurst   int            `koanf:"subject_burst"`
	MaxKeys        int            `koanf:"max_keys"`
	TrustedProxies []netip.Prefix `koanf:"trusted_proxies"`
}

// Database configures the connections to PostgreSQL.
type Database struct {
	Host        string `koanf:"host"`
	Port        int    `koanf:"port"`
	Name        string `koanf:"name"`
	User        string `koanf:"user"`
	Password    string `koanf:"password"` // never in config.yaml, only in the environment
	SSLMode     string `koanf:"sslmode"`
	SSLRootCert string `koanf:"sslrootcert"`

	MaxConns                 int32         `koanf:"max_conns"`
	AcquireTimeout           time.Duration `koanf:"acquire_timeout"`
	LockTimeout              time.Duration `koanf:"lock_timeout"`
	StatementTimeout         time.Duration `koanf:"statement_timeout"`
	IdleInTransactionTimeout time.Duration `koanf:"idle_in_transaction_timeout"`
}

// QueryLimit is how long the service waits for all statements of a request
// together. It is a little longer than statement_timeout, so normally the server
// ends a slow statement, and the connection can be used again. This limit is for
// a server that does not answer any more.
func (d Database) QueryLimit() time.Duration { return d.StatementTimeout + time.Second }

// Kafka configures the connections to Kafka.
type Kafka struct {
	Brokers        []string      `koanf:"brokers"`
	Topic          string        `koanf:"topic"`
	ProduceTimeout time.Duration `koanf:"produce_timeout"`
	TLS            bool          `koanf:"tls"`
	SASLMechanism  string        `koanf:"sasl_mechanism"` // empty means no login
	Username       string        `koanf:"username"`
	Password       string        `koanf:"password"` // never in config.yaml, only in the environment
}

// Relay configures how events get from the outbox to Kafka.
type Relay struct {
	BatchSize    int           `koanf:"batch_size"`
	PollInterval time.Duration `koanf:"poll_interval"`
	Retention    time.Duration `koanf:"retention"`
}

// Shutdown bounds each step of a graceful shutdown.
type Shutdown struct {
	DrainDelay       time.Duration `koanf:"drain_delay"`
	HTTPTimeout      time.Duration `koanf:"http_timeout"`
	RelayTimeout     time.Duration `koanf:"relay_timeout"`
	TelemetryTimeout time.Duration `koanf:"telemetry_timeout"`
}

// Log configures logging.
type Log struct {
	Level slog.Level `koanf:"level"`
}

// Telemetry configures tracing. An empty OTLPEndpoint turns trace export off.
type Telemetry struct {
	Environment  string  `koanf:"environment"`
	OTLPEndpoint string  `koanf:"otlp_endpoint"`
	OTLPInsecure bool    `koanf:"otlp_insecure"`
	SampleRatio  float64 `koanf:"sample_ratio"`
}

// Load reads the YAML file at path, applies the XMAPI_* variables found in
// environ ("KEY=value", as returned by os.Environ) and validates the result.
func Load(path string, environ []string) (Config, error) {
	k := koanf.New(".")
	if err := k.Load(file.Provider(path), yaml.Parser()); err != nil {
		return Config{}, fmt.Errorf("reading config file %q: %w", path, err)
	}
	if err := checkFile(k); err != nil {
		return Config{}, fmt.Errorf("invalid config file %q:\n%w", path, err)
	}
	envVars := env.Provider(".", env.Opt{
		Prefix:        envPrefix,
		TransformFunc: envKey,
		EnvironFunc:   func() []string { return environ },
	})
	if err := k.Load(envVars, nil); err != nil {
		return Config{}, fmt.Errorf("reading environment variables: %w", err)
	}

	var cfg Config
	err := k.UnmarshalWithConf("", &cfg, koanf.UnmarshalConf{
		DecoderConfig: &mapstructure.DecoderConfig{
			// A misspelled key must stop the service, not be ignored.
			ErrorUnused: true,
			DecodeHook: mapstructure.ComposeDecodeHookFunc(
				parseScalar,
				mapstructure.StringToWeakSliceHookFunc(","), // environment variables are always strings
				// Must come before the next one, which accepts an empty network.
				mapstructure.StringToNetIPPrefixHookFunc(),
				mapstructure.TextUnmarshallerHookFunc(), // slog.Level
			),
		},
	})
	if err != nil {
		return Config{}, fmt.Errorf("decoding config: %w", err)
	}
	if err := cfg.validate(); err != nil {
		return Config{}, fmt.Errorf("invalid config:\n%w", err)
	}
	return cfg, nil
}

// checkFile checks what is allowed in an environment variable but not in the file.
func checkFile(k *koanf.Koanf) error {
	var errs []error
	for key, value := range k.All() {
		// Without this, "tls:" would silently mean false.
		errs = append(errs, check(value != nil, key, `must have a value; use "" for an empty text`))
	}
	for _, key := range []string{"database.password", "kafka.password"} {
		name := envPrefix + strings.ToUpper(strings.ReplaceAll(key, ".", "__"))
		errs = append(errs, check(!k.Exists(key), key, "must not be in the file, only in the environment: "+name))
	}
	return errors.Join(errs...)
}

// parseScalar reads times, numbers and switches from their text, from the file
// in the same way as from the environment. The library alone would read 168 as
// 168 nanoseconds and 1.9 as 1, and cut off what is too big.
func parseScalar(_, to reflect.Type, value any) (any, error) {
	text := fmt.Sprint(value)
	if to == reflect.TypeFor[time.Duration]() {
		return time.ParseDuration(text)
	}
	if to.PkgPath() != "" {
		return value, nil // a type such as slog.Level, which can read itself
	}
	switch to.Kind() {
	case reflect.Bool:
		return strconv.ParseBool(text)
	case reflect.Int, reflect.Int32:
		return strconv.ParseInt(text, 10, to.Bits())
	case reflect.Float64:
		return strconv.ParseFloat(text, 64)
	default:
		return value, nil
	}
}

// envKey maps XMAPI_HTTP__READ_TIMEOUT to http.read_timeout.
func envKey(key, value string) (string, any) {
	key = strings.TrimPrefix(key, envPrefix)
	return strings.ToLower(strings.ReplaceAll(key, "__", ".")), value
}

// validate reports every invalid value at once, one per line.
func (c Config) validate() error {
	return errors.Join(
		checkAddr("http.addr", c.HTTP.Addr),
		checkPositive("http.read_header_timeout", c.HTTP.ReadHeaderTimeout),
		checkPositive("http.read_timeout", c.HTTP.ReadTimeout),
		checkPositive("http.write_timeout", c.HTTP.WriteTimeout),
		checkPositive("http.idle_timeout", c.HTTP.IdleTimeout),
		checkPositive("http.max_header_bytes", c.HTTP.MaxHeaderBytes),
		checkPositive("http.max_in_flight", c.HTTP.MaxInFlight),
		checkAddr("admin.addr", c.Admin.Addr),
		checkNotEmpty("auth.public_key_file", c.Auth.PublicKeyFile),
		// The JWT library would not check an empty issuer at all.
		checkNotEmpty("auth.issuer", c.Auth.Issuer),
		checkNotEmpty("auth.audience", c.Auth.Audience),
		c.RateLimit.validate(),
		c.Database.validate(),
		c.checkTimeouts(),
		c.Kafka.validate(),
		checkPositive("relay.batch_size", c.Relay.BatchSize),
		checkPositive("relay.poll_interval", c.Relay.PollInterval),
		checkPositive("relay.retention", c.Relay.Retention),
		check(c.Shutdown.DrainDelay >= 0, "shutdown.drain_delay", "must not be negative"),
		checkPositive("shutdown.http_timeout", c.Shutdown.HTTPTimeout),
		checkPositive("shutdown.relay_timeout", c.Shutdown.RelayTimeout),
		checkPositive("shutdown.telemetry_timeout", c.Shutdown.TelemetryTimeout),
		checkNotEmpty("telemetry.environment", c.Telemetry.Environment),
		c.Telemetry.checkEndpoint(),
		// Written this way round so that NaN fails too.
		check(c.Telemetry.SampleRatio >= 0 && c.Telemetry.SampleRatio <= 1,
			"telemetry.sample_ratio", "must be between 0 and 1"),
	)
}

// checkTimeouts checks that the limits of a request fit into each other. If an
// outer one ended first, the client would lose the connection without an answer.
func (c Config) checkTimeouts() error {
	database := c.Database.AcquireTimeout + c.Database.QueryLimit()
	request := c.HTTP.ReadTimeout + database
	return errors.Join(
		check(c.HTTP.ReadHeaderTimeout <= c.HTTP.ReadTimeout,
			"http.read_header_timeout", "must not be longer than http.read_timeout"),
		check(c.HTTP.WriteTimeout > request, "http.write_timeout", "must be longer than "+request.String()+
			", which is http.read_timeout + database.acquire_timeout + database.statement_timeout + 1s"),
		check(c.Shutdown.HTTPTimeout > database, "shutdown.http_timeout", "must be longer than "+database.String()+
			", which is database.acquire_timeout + database.statement_timeout + 1s"),
	)
}

func (r RateLimit) validate() error {
	return errors.Join(
		checkPositive("rate_limit.ip_rate", r.IPRate),
		checkPositive("rate_limit.ip_burst", r.IPBurst),
		checkPositive("rate_limit.subject_rate", r.SubjectRate),
		checkPositive("rate_limit.subject_burst", r.SubjectBurst),
		checkPositive("rate_limit.max_keys", r.MaxKeys),
	)
}

func (d Database) validate() error {
	return errors.Join(
		checkNotEmpty("database.host", d.Host),
		check(d.Port >= 1 && d.Port <= 65535, "database.port", "must be between 1 and 65535"),
		checkNotEmpty("database.name", d.Name),
		checkNotEmpty("database.user", d.User),
		// PostgreSQL also has "allow" and "prefer", but they can silently fall
		// back to a connection without TLS.
		check(slices.Contains([]string{"disable", "require", "verify-ca", "verify-full"}, d.SSLMode),
			"database.sslmode", "must be disable, require, verify-ca or verify-full"),
		checkPositive("database.max_conns", d.MaxConns),
		checkPositive("database.acquire_timeout", d.AcquireTimeout),
		checkServerTimeout("database.lock_timeout", d.LockTimeout),
		checkServerTimeout("database.statement_timeout", d.StatementTimeout),
		checkServerTimeout("database.idle_in_transaction_timeout", d.IdleInTransactionTimeout),
	)
}

func (k Kafka) validate() error {
	errs := []error{
		check(len(k.Brokers) > 0, "kafka.brokers", "must not be empty"),
		// Events are saved with their topic. With a name that Kafka refuses, they
		// could never be sent, not even after the setting is corrected.
		check(validTopic(k.Topic), "kafka.topic", "must be 1 to 249 letters, digits, dots, dashes or underscores"),
		checkPositive("kafka.produce_timeout", k.ProduceTimeout),
		check(slices.Contains([]string{"", "SCRAM-SHA-256", "SCRAM-SHA-512"}, k.SASLMechanism),
			"kafka.sasl_mechanism", "must be empty, SCRAM-SHA-256 or SCRAM-SHA-512"),
	}
	for _, broker := range k.Brokers {
		errs = append(errs, checkAddr("kafka.brokers", broker))
	}
	if k.SASLMechanism != "" {
		errs = append(errs, checkNotEmpty("kafka.username", k.Username), checkNotEmpty("kafka.password", k.Password))
	}
	return errors.Join(errs...)
}

// validTopic reports whether Kafka allows a topic with this name.
func validTopic(name string) bool {
	return len(name) >= 1 && len(name) <= 249 && name != "." && name != ".." &&
		!strings.ContainsFunc(name, func(r rune) bool {
			return (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (r < '0' || r > '9') && !strings.ContainsRune("._-", r)
		})
}

func (t Telemetry) checkEndpoint() error {
	if t.OTLPEndpoint == "" {
		return nil
	}
	return checkAddr("telemetry.otlp_endpoint", t.OTLPEndpoint)
}

func check(ok bool, key, msg string) error {
	if ok {
		return nil
	}
	return errors.New(key + ": " + msg)
}

func checkNotEmpty(key, v string) error {
	return check(v != "", key, "must not be empty")
}

// checkServerTimeout checks a limit that PostgreSQL enforces. It counts in
// milliseconds and takes 0 as "no limit".
func checkServerTimeout(key string, v time.Duration) error {
	return check(v >= time.Millisecond, key, "must be at least 1ms")
}

func checkPositive[T int | int32 | time.Duration](key string, v T) error {
	return check(v > 0, key, "must be greater than 0")
}

func checkAddr(key, addr string) error {
	_, port, err := net.SplitHostPort(addr)
	if err == nil {
		_, err = strconv.ParseUint(port, 10, 16)
	}
	return check(err == nil && !strings.Contains(addr, " "), key, "must be host:port or :port with a numeric port, without spaces")
}
