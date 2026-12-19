package migrations

import "embed"

// Initial is the complete idempotent control-plane schema.
//
//go:embed 001_initial.sql
var Initial string

//go:embed *.sql
var Files embed.FS

const Version = 11
