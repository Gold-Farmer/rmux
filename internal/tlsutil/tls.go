package tlsutil

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// ServerTLS holds the loaded TLS config and the leaf certificate's SHA-256 fingerprint.
type ServerTLS struct {
	Config      *tls.Config
	Fingerprint string
	CertFile    string
	KeyFile     string
}

// LoadOrGenerateServerTLS loads a user-supplied cert/key pair or auto-generates an ECDSA P-256
// self-signed certificate covering localhost, hostname, and all local interface IPs.
func LoadOrGenerateServerTLS(certFile, keyFile, autoDir string) (*ServerTLS, error) {
	if certFile == "" || keyFile == "" {
		if autoDir == "" {
			home, _ := os.UserHomeDir()
			if home == "" {
				home = os.TempDir()
			}
			autoDir = filepath.Join(home, ".config", "rtd", "tls")
		}
		if err := os.MkdirAll(autoDir, 0700); err != nil {
			return nil, fmt.Errorf("create tls dir: %w", err)
		}
		certFile = filepath.Join(autoDir, "cert.pem")
		keyFile = filepath.Join(autoDir, "key.pem")

		if !fileExists(certFile) || !fileExists(keyFile) {
			if err := generateSelfSignedCert(certFile, keyFile); err != nil {
				return nil, fmt.Errorf("generate self-signed cert: %w", err)
			}
		}
	}

	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("load tls keypair: %w", err)
	}
	if len(cert.Certificate) == 0 {
		return nil, errors.New("empty certificate chain")
	}

	fp := FingerprintDER(cert.Certificate[0])

	tlsCfg := &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert},
	}

	return &ServerTLS{
		Config:      tlsCfg,
		Fingerprint: fp,
		CertFile:    certFile,
		KeyFile:     keyFile,
	}, nil
}

// FingerprintDER returns the lowercase hex SHA-256 fingerprint of a raw DER certificate.
func FingerprintDER(der []byte) string {
	sum := sha256.Sum256(der)
	return hex.EncodeToString(sum[:])
}

// NormalizeFingerprint strips colons/spaces and lowercases a SHA-256 fingerprint.
func NormalizeFingerprint(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	s = strings.TrimPrefix(s, "sha256:")
	s = strings.ReplaceAll(s, ":", "")
	s = strings.ReplaceAll(s, " ", "")
	return s
}

// NewClientTLSConfig creates a hardened client tls.Config for Hub <-> Peer connections.
// - If pinnedFingerprint is set, verifies the peer leaf certificate's exact SHA-256 fingerprint
//   (preventing MITM even with self-signed certs).
// - If caFile is set, adds that CA to the trusted root pool.
// - Otherwise uses system roots with TLS 1.2+ (preferring TLS 1.3).
func NewClientTLSConfig(caFile, pinnedFingerprint string) (*tls.Config, error) {
	cfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
	}

	if caFile != "" {
		pemData, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("read tls ca file %s: %w", caFile, err)
		}
		pool, err := x509.SystemCertPool()
		if err != nil || pool == nil {
			pool = x509.NewCertPool()
		}
		if !pool.AppendCertsFromPEM(pemData) {
			return nil, fmt.Errorf("no valid PEM certificates in %s", caFile)
		}
		cfg.RootCAs = pool
	}

	pin := NormalizeFingerprint(pinnedFingerprint)
	if pin != "" {
		// Pinning mode: bypass hostname/CA chain check ONLY because we strictly verify
		// the exact SHA-256 fingerprint of the presented leaf certificate in VerifyPeerCertificate.
		cfg.InsecureSkipVerify = true
		cfg.VerifyPeerCertificate = func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
			if len(rawCerts) == 0 {
				return errors.New("peer presented no TLS certificate")
			}
			got := FingerprintDER(rawCerts[0])
			if got != pin {
				return fmt.Errorf("TLS certificate fingerprint mismatch: got %s, expected %s", got, pin)
			}
			return nil
		}
	}

	return cfg, nil
}

func generateSelfSignedCert(certPath, keyPath string) error {
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return err
	}

	serialLimit := new(big.Int).Lsh(big.NewInt(1), 128)
	serial, err := rand.Int(rand.Reader, serialLimit)
	if err != nil {
		return err
	}

	host, _ := os.Hostname()
	dnsNames := []string{"localhost"}
	if host != "" && host != "localhost" {
		dnsNames = append(dnsNames, host)
	}

	ipAddrs := []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")}
	if addrs, err := net.InterfaceAddrs(); err == nil {
		for _, a := range addrs {
			if ipNet, ok := a.(*net.IPNet); ok && ipNet.IP != nil && !ipNet.IP.IsLoopback() {
				ipAddrs = append(ipAddrs, ipNet.IP)
			}
		}
	}

	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName:   "rtd-self-signed",
			Organization: []string{"RemoteTmux"},
		},
		NotBefore:             now.Add(-5 * time.Minute),
		NotAfter:              now.Add(365 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		DNSNames:              dnsNames,
		IPAddresses:           ipAddrs,
	}

	derBytes, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		return err
	}

	certOut, err := os.OpenFile(certPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0644)
	if err != nil {
		return err
	}
	defer certOut.Close()
	if err := pem.Encode(certOut, &pem.Block{Type: "CERTIFICATE", Bytes: derBytes}); err != nil {
		return err
	}

	keyBytes, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		return err
	}
	keyOut, err := os.OpenFile(keyPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0600)
	if err != nil {
		return err
	}
	defer keyOut.Close()
	return pem.Encode(keyOut, &pem.Block{Type: "EC PRIVATE KEY", Bytes: keyBytes})
}

func fileExists(p string) bool {
	info, err := os.Stat(p)
	return err == nil && !info.IsDir()
}
