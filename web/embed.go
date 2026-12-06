package web

import "embed"

//go:embed index.html
var IndexHTML []byte

//go:embed login.html
var LoginHTML []byte

//go:embed assets
var AssetsFS embed.FS
