// Package migrations embeds the SQL migration files in this directory.
package migrations

import "embed"

// FS holds every SQL migration, named NNNN_name.sql, in lexical order.
//
//go:embed *.sql
var FS embed.FS
