package web

import "embed"

//go:embed index.html app.js style.css manifest.json vendor/*
var Assets embed.FS
