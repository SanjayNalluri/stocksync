package web

import _ "embed"

// Index is the dashboard page, built into the Go binary at compile time.
//
//go:embed index.html
var Index []byte