//go:build integration

package postgres

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"testing"

	"github.com/innoglobe/xmapi/internal/config"
	"github.com/innoglobe/xmapi/internal/testenv"
)

// server is the PostgreSQL server that all tests of this package share.
var server *testenv.Postgres //nolint:gochecknoglobals // TestMain has no other way to pass it on

func TestMain(m *testing.M) {
	os.Exit(runWithServer(m))
}

func runWithServer(m *testing.M) int {
	var err error
	server, err = testenv.StartPostgres(context.Background(), func(ctx context.Context, cfg config.Database) error {
		return Migrate(ctx, cfg, slog.New(slog.DiscardHandler))
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer server.Stop()
	return m.Run()
}
