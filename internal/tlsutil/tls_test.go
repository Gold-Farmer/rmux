package tlsutil

import (
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestAutoTLSAndFingerprintPinning(t *testing.T) {
	dir := t.TempDir()
	st, err := LoadOrGenerateServerTLS("", "", dir)
	if err != nil {
		t.Fatalf("LoadOrGenerateServerTLS: %v", err)
	}
	if len(st.Fingerprint) != 64 {
		t.Fatalf("unexpected fingerprint length: %q", st.Fingerprint)
	}

	// Reloading from same dir should reuse the exact same certificate
	st2, err := LoadOrGenerateServerTLS("", "", dir)
	if err != nil {
		t.Fatalf("reload LoadOrGenerateServerTLS: %v", err)
	}
	if st2.Fingerprint != st.Fingerprint {
		t.Fatalf("expected persisted cert fingerprint %s, got %s", st.Fingerprint, st2.Fingerprint)
	}

	// Spin up TLS test server with our auto-generated cert
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("SECURE_OK"))
	}))
	srv.TLS = st.Config
	srv.StartTLS()
	defer srv.Close()

	// 1. Matching pinned fingerprint MUST succeed
	goodCfg, err := NewClientTLSConfig("", st.Fingerprint)
	if err != nil {
		t.Fatalf("NewClientTLSConfig good: %v", err)
	}
	goodClient := &http.Client{Transport: &http.Transport{TLSClientConfig: goodCfg}}
	resp, err := goodClient.Get(srv.URL)
	if err != nil {
		t.Fatalf("expected pinned TLS request to succeed, got: %v", err)
	}
	_ = resp.Body.Close()
	if resp.TLS == nil || resp.TLS.Version < tls.VersionTLS13 {
		t.Fatalf("expected TLS 1.3, got %v", resp.TLS)
	}

	// 2. Wrong pinned fingerprint MUST fail (MITM protection)
	badCfg, err := NewClientTLSConfig("", "0000000000000000000000000000000000000000000000000000000000000000")
	if err != nil {
		t.Fatalf("NewClientTLSConfig bad: %v", err)
	}
	badClient := &http.Client{Transport: &http.Transport{TLSClientConfig: badCfg}}
	if _, err := badClient.Get(srv.URL); err == nil {
		t.Fatalf("expected wrong pinned fingerprint to be rejected")
	}
}
