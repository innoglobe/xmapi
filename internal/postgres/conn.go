// Package postgres stores companies and their events in PostgreSQL.
package postgres

import (
	"net"
	"net/url"
	"strconv"

	"github.com/innoglobe/xmapi/internal/config"
)

// connString returns the settings that every connection needs. The time limits
// are not among them, because they would also stop a long migration.
func connString(cfg config.Database) string {
	params := url.Values{
		"application_name": {"xmapi"}, // shown in pg_stat_activity
		"connect_timeout":  {"5"},
		"sslmode":          {cfg.SSLMode},
	}
	if cfg.SSLRootCert != "" {
		params.Set("sslrootcert", cfg.SSLRootCert)
	}
	u := url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword(cfg.User, cfg.Password),
		Host:     net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port)),
		Path:     "/" + cfg.Name,
		RawQuery: params.Encode(),
	}
	return u.String()
}
