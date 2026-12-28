package hub

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// RegisterRequest is sent by a worker rtd node to a Hub's POST /api/peers/register.
type RegisterRequest struct {
	Name    string `json:"name"`
	BaseURL string `json:"base_url"`
	Scheme  string `json:"scheme,omitempty"`
	Port    int    `json:"port,omitempty"`
	Token   string `json:"token,omitempty"`
}

// RegisterResponse is returned by a Hub's POST /api/peers/register.
type RegisterResponse struct {
	OK      bool   `json:"ok"`
	BaseURL string `json:"base_url,omitempty"`
	Token   string `json:"token,omitempty"`
	Error   string `json:"error,omitempty"`
}

// StartHubReporter periodically registers this rtd instance with a central Hub URL
// so you never have to manually list peers on the Hub. If one side has a token and
// the other does not, the token is automatically synced.
func StartHubReporter(ctx context.Context, hubURL string, getToken func() string, adoptToken func(string) bool, nodeName, advertiseURL string, listenPort int, useTLS bool, clientTLS *tls.Config) {
	hubURL = strings.TrimRight(strings.TrimSpace(hubURL), "/")
	if hubURL == "" {
		return
	}
	if getToken == nil {
		getToken = func() string { return "" }
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	if clientTLS != nil {
		transport.TLSClientConfig = clientTLS
	}
	client := &http.Client{Timeout: 8 * time.Second, Transport: transport}

	scheme := "http"
	if useTLS {
		scheme = "https"
	}

	sendOnce := func() {
		curToken := strings.TrimSpace(getToken())
		reqBody := RegisterRequest{
			Name:    nodeName,
			BaseURL: strings.TrimRight(strings.TrimSpace(advertiseURL), "/"),
			Scheme:  scheme,
			Port:    listenPort,
			Token:   curToken,
		}
		data, _ := json.Marshal(reqBody)
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, hubURL+"/api/peers/register", bytes.NewReader(data))
		if err != nil {
			return
		}
		req.Header.Set("Content-Type", "application/json")
		if curToken != "" {
			req.Header.Set("Authorization", "Bearer "+curToken)
		}
		resp, err := client.Do(req)
		if err != nil {
			log.Printf("[discover] register to hub %s failed: %v", hubURL, err)
			return
		}
		defer resp.Body.Close()
		if resp.StatusCode >= 300 {
			log.Printf("[discover] register to hub %s returned HTTP %d", hubURL, resp.StatusCode)
			return
		}
		var regResp RegisterResponse
		if err := json.NewDecoder(resp.Body).Decode(&regResp); err == nil {
			if regResp.Token != "" && curToken == "" && adoptToken != nil {
				if adoptToken(regResp.Token) {
					log.Printf("[discover] synced auth token from hub %s", hubURL)
				}
			}
		}
	}

	sendOnce()
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			sendOnce()
		}
	}
}

type udpBeacon struct {
	Service string `json:"svc"`
	Scheme  string `json:"scheme,omitempty"`
	Name    string `json:"name"`
	Port    int    `json:"port"`
	TS      int64  `json:"ts"`
	Sig     string `json:"sig"`
}

const openLANDiscoveryKey = "rtd-lan-open"

func effectiveBeaconKey(token string) string {
	if token == "" {
		return openLANDiscoveryKey
	}
	return token
}

func signBeacon(token, scheme, name string, port int, ts int64) string {
	if scheme == "" {
		scheme = "http"
	}
	mac := hmac.New(sha256.New, []byte(effectiveBeaconKey(token)))
	_, _ = fmt.Fprintf(mac, "rtd|%s|%s|%d|%d", scheme, name, port, ts)
	return hex.EncodeToString(mac.Sum(nil))
}

func verifyBeacon(token string, b udpBeacon, now time.Time) bool {
	if b.Service != "rtd" || b.Name == "" || b.Port <= 0 || b.Port > 65535 {
		return false
	}
	diff := now.Unix() - b.TS
	if diff < -60 || diff > 60 {
		return false
	}
	expected := signBeacon(token, b.Scheme, b.Name, b.Port, b.TS)
	return hmac.Equal([]byte(expected), []byte(b.Sig))
}

func verifyBeaconForDiscovery(curToken string, b udpBeacon, now time.Time) bool {
	if verifyBeacon(curToken, b, now) {
		return true
	}
	return curToken != "" && verifyBeacon("", b, now)
}

// StartLANDiscovery broadcasts HMAC-signed presence beacons over UDP and listens for
// peers sharing the same token (or open mode when no token is configured) on the local network.
func StartLANDiscovery(ctx context.Context, agg *Aggregator, nodeName string, httpPort, udpPort int, getToken func() string, useTLS bool) {
	if httpPort <= 0 || udpPort <= 0 {
		return
	}
	if getToken == nil {
		getToken = func() string { return "" }
	}
	scheme := "http"
	if useTLS {
		scheme = "https"
	}

	go listenUDPBeacons(ctx, agg, nodeName, udpPort, getToken)
	go broadcastUDPBeacons(ctx, nodeName, scheme, httpPort, udpPort, getToken)
}

func listenUDPBeacons(ctx context.Context, agg *Aggregator, selfName string, udpPort int, getToken func() string) {
	pc, err := net.ListenPacket("udp4", fmt.Sprintf(":%d", udpPort))
	if err != nil {
		log.Printf("[discover] UDP listen on :%d unavailable: %v", udpPort, err)
		return
	}
	defer pc.Close()

	go func() {
		<-ctx.Done()
		_ = pc.Close()
	}()

	log.Printf("[discover] LAN UDP auto-discovery listening on :%d", udpPort)
	buf := make([]byte, 2048)
	for {
		n, addr, err := pc.ReadFrom(buf)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			continue
		}
		var b udpBeacon
		if err := json.Unmarshal(buf[:n], &b); err != nil {
			continue
		}
		curToken := strings.TrimSpace(getToken())
		if b.Name == selfName || !verifyBeaconForDiscovery(curToken, b, time.Now()) {
			continue
		}
		udpAddr, ok := addr.(*net.UDPAddr)
		if !ok || udpAddr.IP == nil {
			continue
		}
		scheme := b.Scheme
		if scheme != "https" {
			scheme = "http"
		}
		peerURL := fmt.Sprintf("%s://%s:%d", scheme, udpAddr.IP.String(), b.Port)
		if existing, exists := agg.getPeerConfig(b.Name); exists && existing.BaseURL == peerURL && existing.Token == curToken {
			continue
		}
		if err := agg.UpsertPeer(PeerConfig{
			Name:    b.Name,
			BaseURL: peerURL,
			Token:   curToken,
		}, false); err == nil {
			log.Printf("[discover] auto-discovered LAN peer %q at %s", b.Name, peerURL)
		}
	}
}

func lanBroadcastAddrs(udpPort int) []*net.UDPAddr {
	seen := make(map[string]struct{})
	var out []*net.UDPAddr
	add := func(ip net.IP) {
		ip4 := ip.To4()
		if ip4 == nil {
			return
		}
		key := ip4.String()
		if _, ok := seen[key]; ok {
			return
		}
		seen[key] = struct{}{}
		out = append(out, &net.UDPAddr{IP: ip4, Port: udpPort})
	}

	if ifaces, err := net.Interfaces(); err == nil {
		for _, iface := range ifaces {
			if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 || iface.Flags&net.FlagBroadcast == 0 {
				continue
			}
			addrs, err := iface.Addrs()
			if err != nil {
				continue
			}
			for _, a := range addrs {
				ipNet, ok := a.(*net.IPNet)
				if !ok || ipNet.IP == nil {
					continue
				}
				ip4 := ipNet.IP.To4()
				if ip4 == nil || ip4.IsLoopback() || len(ipNet.Mask) != net.IPv4len {
					continue
				}
				ones, bits := ipNet.Mask.Size()
				if bits != 32 || ones >= 31 {
					continue
				}
				bcast := make(net.IP, net.IPv4len)
				for i := 0; i < net.IPv4len; i++ {
					bcast[i] = ip4[i] | ^ipNet.Mask[i]
				}
				add(bcast)
			}
		}
	}
	add(net.IPv4bcast)
	return out
}

func broadcastUDPBeacons(ctx context.Context, selfName, scheme string, httpPort, udpPort int, getToken func() string) {
	conn, err := net.ListenPacket("udp4", ":0")
	if err != nil {
		log.Printf("[discover] UDP broadcast setup skipped: %v", err)
		return
	}
	defer conn.Close()

	send := func() {
		ts := time.Now().Unix()
		curToken := strings.TrimSpace(getToken())
		b := udpBeacon{
			Service: "rtd",
			Scheme:  scheme,
			Name:    selfName,
			Port:    httpPort,
			TS:      ts,
			Sig:     signBeacon(curToken, scheme, selfName, httpPort, ts),
		}
		data, err := json.Marshal(b)
		if err != nil {
			return
		}
		for _, dst := range lanBroadcastAddrs(udpPort) {
			_, _ = conn.WriteTo(data, dst)
		}
	}

	send()
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			send()
		}
	}
}

// ParseListenPort extracts the TCP port from a listen address like "0.0.0.0:7681" or ":7681".
func ParseListenPort(listenAddr string) int {
	_, portStr, err := net.SplitHostPort(listenAddr)
	if err != nil {
		return 0
	}
	p, _ := strconv.Atoi(portStr)
	return p
}

// ResolveRemotePeerURL determines the reachable BaseURL for a registering peer.
// If the peer provided BaseURL explicitly, use it; otherwise infer IP from r.RemoteAddr + peer's Port.
func ResolveRemotePeerURL(req RegisterRequest, remoteAddr string) (string, error) {
	if strings.TrimSpace(req.BaseURL) != "" {
		return strings.TrimRight(strings.TrimSpace(req.BaseURL), "/"), nil
	}
	if req.Port <= 0 || req.Port > 65535 {
		return "", fmt.Errorf("either base_url or valid port is required")
	}
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		host = remoteAddr
	}
	if strings.Contains(host, ":") && !strings.HasPrefix(host, "[") {
		host = "[" + host + "]"
	}
	scheme := req.Scheme
	if scheme != "https" {
		scheme = "http"
	}
	return fmt.Sprintf("%s://%s:%d", scheme, host, req.Port), nil
}
