package web

import "embed"

//go:embed index.html app.js terminal-geometry.js terminal-session.js style.css manifest.json vendor/*
var Assets embed.FS
