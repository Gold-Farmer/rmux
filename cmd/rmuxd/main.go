package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Gold-Farmer/rmux/internal/config"
	"github.com/Gold-Farmer/rmux/internal/detector"
	"github.com/Gold-Farmer/rmux/internal/hub"
	"github.com/Gold-Farmer/rmux/internal/notify"
	"github.com/Gold-Farmer/rmux/internal/server"
	"github.com/Gold-Farmer/rmux/internal/tlsutil"
	"github.com/Gold-Farmer/rmux/internal/tmux"
)

var (
	version   = "dev"
	commit    = "none"
	buildDate = "unknown"
)

func main() {
	cfg := config.Load()
	if cfg.ShowVersion {
		fmt.Printf("rmuxd %s (commit %s, built %s)\n", version, commit, buildDate)
		return
	}
	if err := cfg.ValidateTLS(); err != nil {
		log.Fatalf("[rmuxd] TLS config error: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	host := cfg.NodeName
	if host == "" {
		host, _ = os.Hostname()
	}
	if host == "" {
		host = "local"
	}

	var serverTLS *tlsutil.ServerTLS
	if cfg.TLSEnabled() {
		var err error
		serverTLS, err = tlsutil.LoadOrGenerateServerTLS(cfg.TLSCert, cfg.TLSKey, cfg.TLSDir)
		if err != nil {
			log.Fatalf("[rmuxd] TLS setup error: %v", err)
		}
	}

	clientTLS, err := tlsutil.NewClientTLSConfig(cfg.TLSCA, cfg.TLSPin)
	if err != nil {
		log.Fatalf("[rmuxd] client TLS setup error: %v", err)
	}

	mgr := tmux.NewServerManager(cfg.TmuxBin, cfg.SocketName, cfg.SocketPath)

	ruleStore, err := detector.NewRuleStore(cfg.RulesFile)
	if err != nil {
		log.Fatalf("[rmuxd] load rules error: %v", err)
	}

	notifier, err := notify.NewManager(200, cfg.NotifyConfig)
	if err != nil {
		log.Fatalf("[rmuxd] load notify config error: %v", err)
	}

	var llm *detector.LLMClassifier
	if cfg.LLMEnabled() {
		llm = detector.NewLLMClassifier(cfg.LLMEndpoint, cfg.LLMAPIKey, cfg.LLMModel, cfg.LLMTimeout)
		log.Printf("[rmuxd] LLM classifier enabled: model=%s endpoint=%s", cfg.LLMModel, cfg.LLMEndpoint)
	} else {
		log.Printf("[rmuxd] Running in auto-discover tmux Control Mode (-C) + local filter/rules")
	}

	watcher := detector.NewWatcher(
		mgr,
		llm,
		ruleStore,
		cfg.IgnoreSessions,
		cfg.SyncInterval,
		cfg.SettleDelay,
		cfg.QuietThreshold,
		cfg.LLMDelay,
	)
	go watcher.Start(ctx)

	initialPeers, err := hub.ParsePeersFlag(cfg.Peers)
	if err != nil {
		log.Fatalf("[rmuxd] invalid --peers: %v", err)
	}
	agg := hub.NewAggregator(host, watcher, cfg.PeersFile, clientTLS)
	adoptToken := func(tok string) bool {
		adopted, matched := cfg.AdoptToken(tok)
		if adopted {
			agg.ApplySyncedToken(tok)
		}
		return matched
	}
	agg.SetTokenSync(cfg.GetToken, adoptToken)
	agg.SetLocalLLMEnabled(cfg.LLMEnabled())
	agg.SetVersion(version)
	resCfg := hub.DefaultResourceMonitorConfig()
	resCfg.CheckInterval = cfg.ResourceCheckInterval
	resCfg.MemPercent = cfg.AlertMemPercent
	resCfg.DiskPercent = cfg.AlertDiskPercent
	resCfg.CPUPercent = cfg.AlertCPUPercent
	agg.SetResourceMonitorConfig(resCfg)
	agg.SetStandbyMode(true, 0)
	if err := agg.Start(ctx, initialPeers); err != nil {
		log.Fatalf("[rmuxd] start hub aggregator error: %v", err)
	}

	// Bridge Hub events into the independent Notification/Alerts Manager
	go func() {
		ch, cancel := agg.Subscribe()
		defer cancel()
		for {
			select {
			case <-ctx.Done():
				return
			case ev := <-ch:
				bridgeHubEvent(notifier, host, ev)
			}
		}
	}()

	listenPort := hub.ParseListenPort(cfg.ListenAddr)
	agg.SetSelfEndpoint(cfg.AdvertiseURL, listenPort, cfg.TLSEnabled())
	if cfg.HubURL != "" {
		log.Printf("[rmuxd] Auto-registering node %q to Hub %s", host, cfg.HubURL)
		go hub.StartHubReporter(ctx, agg, cfg.HubURL, cfg.GetToken, adoptToken, host, cfg.AdvertiseURL, listenPort, cfg.TLSEnabled(), clientTLS)
	}
	if cfg.Discover {
		hub.StartLANDiscovery(ctx, agg, host, listenPort, cfg.DiscoverPort, cfg.GetToken, cfg.TLSEnabled())
	}

	srv := server.New(cfg, mgr, watcher, agg, ruleStore, notifier)
	srv.SetVersion(version)
	httpServer := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	scheme := "http"
	if serverTLS != nil {
		scheme = "https"
	}

	log.Printf("============================================================")
	log.Printf("  rmuxd (RemoteTmux Daemon) listening on %s://%s", scheme, cfg.ListenAddr)
	if serverTLS != nil {
		log.Printf("  TLS 1.3 enabled (cert=%s)", serverTLS.CertFile)
		log.Printf("  TLS SHA-256 Pin: %s", serverTLS.Fingerprint)
	} else {
		log.Printf("  WARNING: Running plaintext HTTP (use --tls-auto or VPN/Tailscale/SSH tunnel!)")
	}
	if cfg.SocketName != "" {
		log.Printf("  tmux server mode: pinned (-L %s)", cfg.SocketName)
	} else if cfg.SocketPath != "" {
		log.Printf("  tmux server mode: pinned (-S %s)", cfg.SocketPath)
	} else {
		log.Printf("  tmux server mode: auto-discover (%s)", tmux.DefaultSocketDir())
	}
	if len(initialPeers) > 0 || cfg.PeersFile != "" {
		log.Printf("  Hub aggregation: on-demand standby (%d initial peers)", len(initialPeers))
	} else {
		log.Printf("  Hub aggregation: on-demand standby")
	}
	if cfg.GetToken() == "" {
		log.Printf("  Auth Token: disabled (open mode; auto-syncs if connected to a tokenized peer)")
	} else if cfg.TokenFromEnv {
		log.Printf("  Auth Token: enabled (configured via flag/env)")
	} else {
		log.Printf("  Auth Token: enabled (loaded from %s)", cfg.TokenFile)
	}
	if cfg.Discover {
		log.Printf("  LAN Auto-Discovery: enabled (UDP :%d)", cfg.DiscoverPort)
	} else {
		log.Printf("  LAN Auto-Discovery: disabled")
	}
	log.Printf("============================================================")

	go func() {
		ln, err := net.Listen("tcp", cfg.ListenAddr)
		if err != nil {
			log.Fatalf("listen error: %v", err)
		}
		if serverTLS != nil {
			ln = tls.NewListener(ln, serverTLS.Config)
		}
		if err := httpServer.Serve(ln); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http server error: %v", err)
		}
	}()

	<-ctx.Done()
	log.Printf("[rmuxd] Shutting down...")
	mgr.CloseAll()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpServer.Shutdown(shutdownCtx)
}

func bridgeHubEvent(notifier *notify.Manager, host string, ev hub.HubEvent) {
	switch ev.Type {
	case "attention":
		if ev.Pane != nil {
			kind := notify.KindNeedsAttention
			title := "需干预: " + ev.Pane.Target
			if ev.Pane.Status == detector.StatusError {
				kind = notify.KindError
				title = "异常: " + ev.Pane.Target
			}
			notifier.Publish(notify.Alert{
				ID:               ev.EventID,
				Kind:             kind,
				Node:             ev.Pane.Node,
				PaneID:           ev.Pane.PaneID,
				Target:           ev.Pane.Target,
				SessionName:      ev.Pane.SessionName,
				Command:          ev.Pane.CurrentCommand,
				Title:            title,
				Body:             ev.Pane.Preview,
				Reason:           ev.Pane.Reason,
				SuggestedActions: ev.Pane.SuggestedActions,
				CreatedAt:        ev.Timestamp,
			})
		}
	case "new_text":
		if ev.Pane != nil && ev.Message != "" {
			notifier.Publish(notify.Alert{
				ID:          ev.EventID,
				Kind:        notify.KindNewText,
				Node:        ev.Pane.Node,
				PaneID:      ev.Pane.PaneID,
				Target:      ev.Pane.Target,
				SessionName: ev.Pane.SessionName,
				Command:     ev.Pane.CurrentCommand,
				Title:       "新输出: " + ev.Pane.Target,
				Body:        ev.Message,
				Reason:      "终端有新文本",
				CreatedAt:   ev.Timestamp,
			})
		}
	case "auto_handled":
		if ev.Message != "" {
			alert := notify.Alert{
				ID:        ev.EventID,
				Kind:      notify.KindAutoHandled,
				Node:      host,
				Title:     "自动规则已处理",
				Body:      ev.Message,
				CreatedAt: ev.Timestamp,
			}
			if ev.Pane != nil {
				if ev.Pane.Node != "" {
					alert.Node = ev.Pane.Node
				}
				alert.PaneID = ev.Pane.PaneID
				alert.Target = ev.Pane.Target
				alert.SessionName = ev.Pane.SessionName
				alert.Command = ev.Pane.CurrentCommand
				if alert.Target != "" {
					alert.Title = "自动规则已处理: " + alert.Target
				}
			}
			notifier.Publish(alert)
		}
	case "node_alert":
		if ev.Title != "" || ev.Message != "" {
			node := ev.Node
			if node == "" {
				node = host
			}
			title := ev.Title
			if title == "" {
				title = "节点异常: " + node
			}
			reason := ev.Reason
			if reason == "" {
				reason = "节点监控告警"
			}
			notifier.Publish(notify.Alert{
				ID:        ev.EventID,
				Kind:      notify.KindError,
				Node:      node,
				Target:    node,
				Title:     title,
				Body:      ev.Message,
				Reason:    reason,
				CreatedAt: ev.Timestamp,
			})
		}
	}
}
