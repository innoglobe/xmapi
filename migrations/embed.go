// Package migrations holds the SQL files that create and change the database.
package migrations

import "embed"

// FS contains the migrations, so that the binary can run them on its own.
//
//go:embed *.sql
var FS embed.FS
