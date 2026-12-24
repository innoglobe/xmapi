package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"time"

	"github.com/innoglobe/xmapi/internal/auth"
	"github.com/innoglobe/xmapi/internal/config"
)

// tokenCommand holds the flags of the token commands. They are for development:
// the service never reads a private key.
type tokenCommand struct {
	privateKey, subject, scope string
	ttl                        time.Duration
}

func (t *tokenCommand) addKeyFlag(flags *flag.FlagSet) {
	flags.StringVar(&t.privateKey, "private-key", "dev/private.pem", "path of the private key")
}

func (t *tokenCommand) addMintFlags(flags *flag.FlagSet) {
	flags.StringVar(&t.subject, "sub", "dev-user", "who the token is for")
	flags.StringVar(&t.scope, "scope", "companies:write", "what the token allows, separated by spaces")
	flags.DurationVar(&t.ttl, "ttl", time.Hour, "how long the token is valid")
}

func (t *tokenCommand) keys(_ context.Context, cfg config.Config, _ io.Writer) error {
	return auth.EnsureKeys(t.privateKey, cfg.Auth.PublicKeyFile)
}

func (t *tokenCommand) mint(_ context.Context, cfg config.Config, stdout io.Writer) error {
	token, err := auth.Mint(cfg.Auth, t.privateKey, t.subject, t.scope, t.ttl)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(stdout, token)
	return err
}
