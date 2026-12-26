package web

import "embed"

//go:embed index.html app.js style.css manifest.json
var Assets embed.FS
