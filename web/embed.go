package web

import _ "embed"

//go:embed index.html
var IndexHTML []byte

//go:embed login.html
var LoginHTML []byte
