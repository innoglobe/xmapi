// Command xmapi is the companies service.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/innoglobe/xmapi/internal/app"
	"github.com/innoglobe/xmapi/internal/config"
	"github.com/innoglobe/xmapi/internal/postgres"
	"github.com/innoglobe/xmapi/internal/telemetry"
)

const usage = `Usage: xmapi <command> [flags]

Commands:
  serve        Run the API
  relay        Send the waiting events to Kafka
  migrate up   Create or update the database tables
  token keys   Create the keys for development if they are missing
  token mint   Print a token for development
  healthcheck  Exit with 0 if the local service is alive
  help         Show this help

Flags of all commands except help:
  --config       Path of the config file (default "config.yaml")

Flags of serve:
  --with-relay   Also run the relay in the same process, for local use

Flags of token keys and token mint:
  --private-key  Path of the private key (default "dev/private.pem")

Flags of token mint:
  --sub          Who the token is for (default "dev-user")
  --scope        What the token allows, separated by spaces (default "companies:write")
  --ttl          How long the token is valid (default 1h)
`

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev" //nolint:gochecknoglobals // the linker can only set a package variable

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	// After the first signal, restore the default behaviour: a second one
	// ends the process at once.
	context.AfterFunc(ctx, stop)
	os.Exit(run(ctx, os.Args[1:], os.Environ(), os.Stdout, os.Stderr))
}

// run executes one command and returns the process exit code: 0 on success,
// 1 if the command failed, 2 if it was called the wrong way.
func run(ctx context.Context, args, environ []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return 2
	}

	name, args := args[0], args[1:]
	if len(args) > 0 && (name == "migrate" || name == "token") {
		name, args = name+" "+args[0], args[1:]
	}
	var parts app.Parts // what serve and relay run
	var token tokenCommand
	serve := func(ctx context.Context, cfg config.Config, stdout io.Writer) error {
		return app.Serve(ctx, cfg, parts, version, telemetry.NewLogger(stdout, cfg.Log.Level))
	}
	var command func(context.Context, config.Config, io.Writer) error
	switch name {
	case "serve":
		parts.API = true
		command = serve
	case "relay":
		parts.Relay = true
		command = serve
	case "migrate up":
		command = migrate
	case "token keys":
		command = token.keys
	case "token mint":
		command = token.mint
	case "healthcheck":
		command = healthcheck
	case "help", "-h", "--help":
		fmt.Fprint(stdout, usage)
		return 0
	default:
		fmt.Fprintf(stderr, "unknown command %q\n\n%s", name, usage)
		return 2
	}

	flags := flag.NewFlagSet(name, flag.ContinueOnError)
	flags.SetOutput(stderr)
	configPath := flags.String("config", "config.yaml", "path of the config file")
	switch name {
	case "serve":
		flags.BoolVar(&parts.Relay, "with-relay", false, "also run the relay in this process")
	case "token keys":
		token.addKeyFlag(flags)
	case "token mint":
		token.addKeyFlag(flags)
		token.addMintFlags(flags)
	}
	if err := flags.Parse(args); errors.Is(err, flag.ErrHelp) {
		return 0
	} else if err != nil {
		return 2 // the flag package has printed the reason
	}
	if flags.NArg() > 0 {
		fmt.Fprintf(stderr, "unexpected argument %q\n", flags.Arg(0))
		return 2
	}

	cfg, err := config.Load(*configPath, environ)
	if err == nil {
		err = command(ctx, cfg, stdout)
	}
	if err != nil {
		fmt.Fprintf(stderr, "xmapi %s: %v\n", name, err)
		return 1
	}
	return 0
}

func migrate(ctx context.Context, cfg config.Config, stdout io.Writer) error {
	return postgres.Migrate(ctx, cfg.Database, telemetry.NewLogger(stdout, cfg.Log.Level))
}

// healthcheck calls /healthz of the service on this machine. The container
// image has no shell or curl, so the binary checks itself.
func healthcheck(ctx context.Context, cfg config.Config, _ io.Writer) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	host, port, err := net.SplitHostPort(cfg.Admin.Addr)
	if err != nil {
		return fmt.Errorf("reading admin.addr: %w", err)
	}
	if ip := net.ParseIP(host); host == "" || ip != nil && ip.IsUnspecified() {
		host = "127.0.0.1" // the server listens on all interfaces
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+net.JoinHostPort(host, port)+"/healthz", nil)
	if err != nil {
		return fmt.Errorf("creating request: %w", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("calling the admin server: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unhealthy: status %d", resp.StatusCode)
	}
	return nil
}
