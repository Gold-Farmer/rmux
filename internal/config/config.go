package config

import (
	"crypto/subtle"
	"errors"
	"flag"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

var tokenMu sync.RWMutex

type Config struct {
	ShowVersion  bool
	ListenAddr   string
	Token        string
	TokenAutoGen bool

	// tmux server connection
	TmuxBin        string
	SocketName     string // tmux -L <name>
	SocketPath     string // tmux -S <path>
	IgnoreSessions string // optional regex to ignore noisy sessions
	RulesFile      string // optional JSON file for filter/auto-action rules
	NotifyConfig   string // optional JSON file for independent alerts/notification policy

	// Multi-host Hub aggregation & auto-discovery
	NodeName     string // optional node display name (defaults to hostname)
	Peers        string // comma-separated peer specs: name=http://host:7681?token=...
	PeersFile    string // optional JSON file to persist remote rtd peers
	HubURL       string // optional central Hub URL to auto-register with (e.g. https://100.74.23.234:7681)
	AdvertiseURL string // optional externally reachable URL for this node
	Discover     bool // enable HMAC-signed LAN UDP auto-discovery
	DiscoverPort int  // UDP port for LAN auto-discovery (default 7682)

	// Transport Security (TLS / HTTPS / WSS)
	TLSAuto    bool   // auto-generate & persist ECDSA P-256 TLS 1.3 certificate
	TLSCert    string // path to TLS certificate PEM
	TLSKey     string // path to TLS private key PEM
	TLSDir     string // directory for auto-generated TLS cert/key
	TLSCA      string // optional trusted CA PEM for Hub <-> Peer HTTPS/WSS
	TLSPin     string // optional SHA-256 cert fingerprint pin for Hub <-> Peer HTTPS/WSS
	CORSOrigin string // optional explicit allowed CORS origin (default: same-origin only)

	// Event-driven detection timings
	SyncInterval   time.Duration // Fallback topology reconciliation interval
	SettleDelay    time.Duration // Debounce after %output stops before inspecting pane
	QuietThreshold time.Duration // Time without output before considered idle
	LLMDelay       time.Duration // Time quiet after activity before calling LLM

	// Host resource exhaustion alert thresholds (0 disables)
	ResourceCheckInterval time.Duration
	AlertMemPercent       float64
	AlertDiskPercent      float64
	AlertCPUPercent       float64

	// Optional OpenAI-compatible LLM classifier
	LLMEndpoint string
	LLMAPIKey   string
	LLMModel    string
	LLMTimeout  time.Duration
}

func Load() *Config {
	cfg := &Config{}

	flag.BoolVar(&cfg.ShowVersion, "version", false, "Print version information and exit")
	flag.StringVar(&cfg.ListenAddr, "listen", envOr("RTMUX_LISTEN", "0.0.0.0:7681"), "HTTP listen address (host:port)")
	flag.StringVar(&cfg.Token, "token", os.Getenv("RTMUX_TOKEN"), "Optional auth bearer token (disabled if empty; auto-synced with connected peers)")
	flag.StringVar(&cfg.TmuxBin, "tmux", envOr("RTMUX_BIN", "tmux"), "Path to tmux binary")
	flag.StringVar(&cfg.SocketName, "L", os.Getenv("RTMUX_SOCKET_NAME"), "tmux server socket name (-L)")
	flag.StringVar(&cfg.SocketPath, "S", os.Getenv("RTMUX_SOCKET_PATH"), "tmux server socket path (-S)")
	flag.StringVar(&cfg.IgnoreSessions, "ignore-sessions", os.Getenv("RTMUX_IGNORE_SESSIONS"), "Regex of tmux session names to ignore")
	flag.StringVar(&cfg.RulesFile, "rules", os.Getenv("RTMUX_RULES_FILE"), "Optional JSON file with custom filter/auto-action rules")
	flag.StringVar(&cfg.NotifyConfig, "notify-config", os.Getenv("RTMUX_NOTIFY_CONFIG"), "Optional JSON file for notification policy (new_text, cooldown, etc.)")
	flag.StringVar(&cfg.NodeName, "node-name", os.Getenv("RTMUX_NODE_NAME"), "Optional node name (defaults to OS hostname)")
	flag.StringVar(&cfg.Peers, "peers", os.Getenv("RTMUX_PEERS"), "Comma-separated remote rtd peers to aggregate (e.g. gpu1=http://100.64.0.2:7681?token=abc)")
	flag.StringVar(&cfg.PeersFile, "peers-file", os.Getenv("RTMUX_PEERS_FILE"), "Optional JSON file to persist remote rtd peers")
	flag.StringVar(&cfg.HubURL, "hub", os.Getenv("RTMUX_HUB"), "Central Hub URL to auto-register this node with (e.g. http://100.74.23.234:7681)")
	flag.StringVar(&cfg.AdvertiseURL, "advertise", os.Getenv("RTMUX_ADVERTISE"), "Optional advertise URL for this node when registering with a Hub")
	flag.BoolVar(&cfg.Discover, "discover", os.Getenv("RTMUX_DISCOVER") == "1" || os.Getenv("RTMUX_DISCOVER") == "true", "Enable LAN UDP auto-discovery for nodes sharing the same --token")
	flag.IntVar(&cfg.DiscoverPort, "discover-port", envIntOr("RTMUX_DISCOVER_PORT", 7682), "UDP port for LAN auto-discovery")

	flag.BoolVar(&cfg.TLSAuto, "tls-auto", os.Getenv("RTMUX_TLS_AUTO") == "1" || os.Getenv("RTMUX_TLS_AUTO") == "true", "Enable built-in HTTPS/WSS with auto-generated TLS 1.3 certificate")
	flag.StringVar(&cfg.TLSCert, "tls-cert", os.Getenv("RTMUX_TLS_CERT"), "Path to TLS certificate PEM file")
	flag.StringVar(&cfg.TLSKey, "tls-key", os.Getenv("RTMUX_TLS_KEY"), "Path to TLS private key PEM file")
	flag.StringVar(&cfg.TLSDir, "tls-dir", os.Getenv("RTMUX_TLS_DIR"), "Directory to store auto-generated TLS cert/key")
	flag.StringVar(&cfg.TLSCA, "tls-ca", os.Getenv("RTMUX_TLS_CA"), "Trusted CA PEM file for Hub <-> Peer TLS verification")
	flag.StringVar(&cfg.TLSPin, "tls-pin", os.Getenv("RTMUX_TLS_PIN"), "Pinned SHA-256 TLS certificate fingerprint for Hub <-> Peer verification")
	flag.StringVar(&cfg.CORSOrigin, "cors-origin", os.Getenv("RTMUX_CORS_ORIGIN"), "Optional explicit CORS origin (default: same-origin only)")

	syncSec := flag.Int("sync", envIntOr("RTMUX_SYNC_SEC", 10), "Fallback tmux session reconciliation interval in seconds")
	settleMs := flag.Int("settle-ms", envIntOr("RTMUX_SETTLE_MS", 1200), "Milliseconds after %output stops before screening pane")
	quietSec := flag.Int("quiet", envIntOr("RTMUX_QUIET_SEC", 12), "Seconds without output before pane is considered idle")
	llmDelaySec := flag.Int("llm-delay", envIntOr("RTMUX_LLM_DELAY_SEC", 6), "Seconds quiet after activity before triggering LLM check")

	resourceCheckSec := flag.Int("resource-check-sec", envIntOr("RTMUX_RESOURCE_CHECK_SEC", 30), "Interval in seconds for host resource exhaustion checks (0 disables)")
	flag.Float64Var(&cfg.AlertMemPercent, "alert-mem-pct", envFloatOr("RTMUX_ALERT_MEM_PCT", 90), "Alert when node memory usage reaches this percent (0 disables)")
	flag.Float64Var(&cfg.AlertDiskPercent, "alert-disk-pct", envFloatOr("RTMUX_ALERT_DISK_PCT", 90), "Alert when any node disk usage reaches this percent (0 disables)")
	flag.Float64Var(&cfg.AlertCPUPercent, "alert-cpu-pct", envFloatOr("RTMUX_ALERT_CPU_PCT", 95), "Alert when node CPU stays above this percent (0 disables)")

	flag.StringVar(&cfg.LLMEndpoint, "llm-endpoint", os.Getenv("RTMUX_LLM_ENDPOINT"), "Optional OpenAI-compatible chat completions endpoint")
	flag.StringVar(&cfg.LLMAPIKey, "llm-key", os.Getenv("RTMUX_LLM_KEY"), "API key for optional LLM classifier")
	flag.StringVar(&cfg.LLMModel, "llm-model", envOr("RTMUX_LLM_MODEL", "gpt-4o-mini"), "Model name for optional LLM classifier")
	llmTimeoutSec := flag.Int("llm-timeout", envIntOr("RTMUX_LLM_TIMEOUT_SEC", 15), "LLM HTTP request timeout in seconds")

	flag.Parse()

	if *syncSec < 3 {
		*syncSec = 3
	}
	if *settleMs < 300 {
		*settleMs = 300
	}
	if *quietSec < 3 {
		*quietSec = 3
	}
	if *llmDelaySec < 2 {
		*llmDelaySec = 2
	}

	cfg.SyncInterval = time.Duration(*syncSec) * time.Second
	cfg.SettleDelay = time.Duration(*settleMs) * time.Millisecond
	cfg.QuietThreshold = time.Duration(*quietSec) * time.Second
	cfg.LLMDelay = time.Duration(*llmDelaySec) * time.Second
	cfg.LLMTimeout = time.Duration(*llmTimeoutSec) * time.Second
	if *resourceCheckSec > 0 {
		cfg.ResourceCheckInterval = time.Duration(*resourceCheckSec) * time.Second
	}

	cfg.Token = strings.TrimSpace(cfg.Token)

	return cfg
}

// GetToken returns the active auth token safely (empty means auth is disabled).
func (c *Config) GetToken() string {
	tokenMu.RLock()
	defer tokenMu.RUnlock()
	return c.Token
}

// AdoptToken reconciles a peer's token with this node's token:
//   - both empty: no token required (adopted=false, matched=true)
//   - local empty, peer non-empty: adopts peer's token (adopted=true, matched=true)
//   - local non-empty, peer empty: keeps local token (adopted=false, matched=true)
//   - both non-empty: returns matched=true only if equal (constant-time)
func (c *Config) AdoptToken(peerToken string) (adopted bool, matched bool) {
	peerToken = strings.TrimSpace(peerToken)
	tokenMu.Lock()
	defer tokenMu.Unlock()
	if c.Token == "" {
		if peerToken == "" {
			return false, true
		}
		c.Token = peerToken
		return true, true
	}
	if peerToken == "" {
		return false, true
	}
	return false, subtle.ConstantTimeCompare([]byte(c.Token), []byte(peerToken)) == 1
}

func (c *Config) LLMEnabled() bool {
	return c.LLMEndpoint != "" && c.LLMModel != ""
}

func (c *Config) TLSEnabled() bool {
	return c.TLSAuto || (strings.TrimSpace(c.TLSCert) != "" && strings.TrimSpace(c.TLSKey) != "")
}

// ValidateTLS rejects partial TLS certificate/key configurations so rtd never
// silently falls back to plaintext HTTP when TLS was partially configured.
func (c *Config) ValidateTLS() error {
	hasCert := strings.TrimSpace(c.TLSCert) != ""
	hasKey := strings.TrimSpace(c.TLSKey) != ""
	if hasCert != hasKey {
		return errors.New("--tls-cert and --tls-key must be specified together")
	}
	return nil
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envIntOr(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}

func envFloatOr(key string, fallback float64) float64 {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.ParseFloat(v, 64); err == nil {
			return n
		}
	}
	return fallback
}
