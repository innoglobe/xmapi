// Package config loads the service configuration from a YAML file and
// environment variables, and validates it.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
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
}

// Admin configures the internal server for health checks and metrics.
type Admin struct {
	Addr string `koanf:"addr"`
}

// Shutdown bounds each step of a graceful shutdown.
type Shutdown struct {
	DrainDelay       time.Duration `koanf:"drain_delay"`
	HTTPTimeout      time.Duration `koanf:"http_timeout"`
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
			// Environment variables are always strings.
			WeaklyTypedInput: true,
			DecodeHook: mapstructure.ComposeDecodeHookFunc(
				mapstructure.StringToTimeDurationHookFunc(),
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
		checkAddr("admin.addr", c.Admin.Addr),
		check(c.Shutdown.DrainDelay >= 0, "shutdown.drain_delay", "must not be negative"),
		checkPositive("shutdown.http_timeout", c.Shutdown.HTTPTimeout),
		checkPositive("shutdown.telemetry_timeout", c.Shutdown.TelemetryTimeout),
		check(c.Telemetry.Environment != "", "telemetry.environment", "must not be empty"),
		c.Telemetry.checkEndpoint(),
		// Written this way round so that NaN fails too.
		check(c.Telemetry.SampleRatio >= 0 && c.Telemetry.SampleRatio <= 1,
			"telemetry.sample_ratio", "must be between 0 and 1"),
	)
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

func checkPositive[T int | time.Duration](key string, v T) error {
	return check(v > 0, key, "must be greater than 0")
}

func checkAddr(key, addr string) error {
	_, port, err := net.SplitHostPort(addr)
	if err == nil {
		_, err = strconv.ParseUint(port, 10, 16)
	}
	return check(err == nil, key, "must be host:port or :port with a numeric port")
}
