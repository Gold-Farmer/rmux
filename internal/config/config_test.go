package config

import (
	"os"
	"path/filepath"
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

func TestDefaultPinsFile(t *testing.T) {
	dir, err := os.UserConfigDir()
	got := DefaultPinsFile()
	if err != nil || dir == "" {
		if got != "" {
			t.Fatalf("DefaultPinsFile() = %q, want empty when UserConfigDir fails", got)
		}
		return
	}
	want := filepath.Join(dir, "rtd", "pins.json")
	if got != want {
		t.Fatalf("DefaultPinsFile() = %q, want %q", got, want)
	}
}
