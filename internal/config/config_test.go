package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestValidateTLSAndTLSEnabled(t *testing.T) {
	tests := []struct {
		name        string
		cfg         Config
		wantErr     bool
		wantEnabled bool
	}{
		{
			name:        "cert without key returns error",
			cfg:         Config{TLSCert: "/path/to/cert.pem"},
			wantErr:     true,
			wantEnabled: false,
		},
		{
			name:        "key without cert returns error",
			cfg:         Config{TLSKey: "/path/to/key.pem"},
			wantErr:     true,
			wantEnabled: false,
		},
		{
			name:        "tls-auto with cert without key returns error",
			cfg:         Config{TLSAuto: true, TLSCert: "/path/to/cert.pem"},
			wantErr:     true,
			wantEnabled: true,
		},
		{
			name:        "both cert and key valid and enabled",
			cfg:         Config{TLSCert: "/path/to/cert.pem", TLSKey: "/path/to/key.pem"},
			wantErr:     false,
			wantEnabled: true,
		},
		{
			name:        "neither cert nor key valid and disabled",
			cfg:         Config{},
			wantErr:     false,
			wantEnabled: false,
		},
		{
			name:        "tls-auto only valid and enabled",
			cfg:         Config{TLSAuto: true},
			wantErr:     false,
			wantEnabled: true,
		},
		{
			name:        "whitespace-only key treated as missing",
			cfg:         Config{TLSCert: "/path/to/cert.pem", TLSKey: "   "},
			wantErr:     true,
			wantEnabled: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.cfg.ValidateTLS()
			if (err != nil) != tc.wantErr {
				t.Fatalf("ValidateTLS() err = %v, wantErr = %v", err, tc.wantErr)
			}
			if got := tc.cfg.TLSEnabled(); got != tc.wantEnabled {
				t.Fatalf("TLSEnabled() = %v, want %v", got, tc.wantEnabled)
			}
		})
	}
}

func TestSetTokenPersistsAndClearsFile(t *testing.T) {
	dir := t.TempDir()
	tokPath := filepath.Join(dir, "rmuxd", "token")
	cfg := &Config{TokenFile: tokPath}

	if err := cfg.SetToken("cluster-alpha"); err != nil {
		t.Fatalf("SetToken failed: %v", err)
	}
	if got := cfg.GetToken(); got != "cluster-alpha" {
		t.Fatalf("GetToken() = %q, want cluster-alpha", got)
	}
	info, err := os.Stat(tokPath)
	if err != nil {
		t.Fatalf("stat token file: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0600 {
		t.Fatalf("token file perm = %o, want 0600", perm)
	}
	data, err := os.ReadFile(tokPath)
	if err != nil {
		t.Fatalf("read token file: %v", err)
	}
	if strings.TrimSpace(string(data)) != "cluster-alpha" {
		t.Fatalf("token file content = %q, want cluster-alpha", string(data))
	}

	if err := cfg.SetToken(""); err != nil {
		t.Fatalf("SetToken empty failed: %v", err)
	}
	if got := cfg.GetToken(); got != "" {
		t.Fatalf("GetToken() after clear = %q, want empty", got)
	}
	if _, err := os.Stat(tokPath); !os.IsNotExist(err) {
		t.Fatalf("expected token file removed after clear, err=%v", err)
	}
}

func TestAdoptTokenPersistsToFile(t *testing.T) {
	tokPath := filepath.Join(t.TempDir(), "token")
	cfg := &Config{TokenFile: tokPath}

	adopted, matched := cfg.AdoptToken("synced-secret")
	if !adopted || !matched {
		t.Fatalf("AdoptToken = (%v, %v), want (true, true)", adopted, matched)
	}
	data, err := os.ReadFile(tokPath)
	if err != nil {
		t.Fatalf("read persisted token: %v", err)
	}
	if strings.TrimSpace(string(data)) != "synced-secret" {
		t.Fatalf("persisted token = %q, want synced-secret", string(data))
	}
}

func TestEnvBoolOr(t *testing.T) {
	t.Setenv("RTMUX_TEST_BOOL", "")
	if !envBoolOr("RTMUX_TEST_BOOL", true) {
		t.Fatalf("empty env should use fallback true")
	}
	t.Setenv("RTMUX_TEST_BOOL", "0")
	if envBoolOr("RTMUX_TEST_BOOL", true) {
		t.Fatalf("0 should return false")
	}
	t.Setenv("RTMUX_TEST_BOOL", "false")
	if envBoolOr("RTMUX_TEST_BOOL", true) {
		t.Fatalf("false should return false")
	}
	t.Setenv("RTMUX_TEST_BOOL", "1")
	if !envBoolOr("RTMUX_TEST_BOOL", false) {
		t.Fatalf("1 should return true")
	}
}
