package main

import (
	"context"
	"crypto/tls"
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
	"github.com/Gold-Farmer/rmux/internal/store"
	"github.com/Gold-Farmer/rmux/internal/tlsutil"
	"github.com/Gold-Farmer/rmux/internal/tmux"
)

func main() {
	cfg := config.Load()
	if err := cfg.ValidateTLS(); err != nil {
		log.Fatalf("[rtd] TLS config error: %v", err)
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
			log.Fatalf("[rtd] TLS setup error: %v", err)
		}
	}

	clientTLS, err := tlsutil.NewClientTLSConfig(cfg.TLSCA, cfg.TLSPin)
	if err != nil {
		log.Fatalf("[rtd] client TLS setup error: %v", err)
	}

	mgr := tmux.NewServerManager(cfg.TmuxBin, cfg.SocketName, cfg.SocketPath)

	ruleStore, err := detector.NewRuleStore(cfg.RulesFile)
	if err != nil {
		log.Fatalf("[rtd] load rules error: %v", err)
	}

	notifier, err := notify.NewManagerWithPins(200, cfg.NotifyConfig, cfg.PinsFile)
	if err != nil {
		log.Fatalf("[rtd] load notify/pins config error: %v", err)
	}

	clusterDB, err := store.Open(cfg.DBFile)
	if err != nil {
		log.Fatalf("[rtd] open sqlite state db %s error: %v", cfg.DBFile, err)
	}
	defer clusterDB.Close()

	if cfg.PinsFile == "" {
		legacyPins := config.DefaultPinsFile()
		if migrated, err := migrateLegacyPins(clusterDB, legacyPins, host); err != nil {
			log.Printf("[rtd] warning: migrate legacy pins from %s failed: %v", legacyPins, err)
		} else if migrated {
			log.Printf("[rtd] migrated legacy pins from %s into %s", legacyPins, clusterDB.Path())
		}
	}

	var llm *detector.LLMClassifier
	if cfg.LLMEnabled() {
		llm = detector.NewLLMClassifier(cfg.LLMEndpoint, cfg.LLMAPIKey, cfg.LLMModel, cfg.LLMTimeout)
		log.Printf("[rtd] LLM classifier enabled: model=%s endpoint=%s", cfg.LLMModel, cfg.LLMEndpoint)
	} else {
		log.Printf("[rtd] Running in auto-discover tmux Control Mode (-C) + local filter/rules")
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
		log.Fatalf("[rtd] invalid --peers: %v", err)
	}
	agg := hub.NewAggregator(host, watcher, cfg.PeersFile, clientTLS)
	agg.SetLocalLLMEnabled(cfg.LLMEnabled())
	agg.SetOnRulesApplied(func() {
		watcher.ReinspectAll(ctx)
	})
	if cfg.AdvertiseURL != "" {
		if err := agg.SetSelfPeer(hub.PeerConfig{Name: host, BaseURL: cfg.AdvertiseURL, Token: cfg.Token}); err != nil {
			log.Printf("[rtd] warning: invalid --advertise URL %q: %v", cfg.AdvertiseURL, err)
		}
	}
	getClusterSnap, applyClusterSnap := hub.WireClusterStore(clusterDB, host, agg, ruleStore, notifier)
	if err := agg.Start(ctx, initialPeers); err != nil {
		log.Fatalf("[rtd] start hub aggregator error: %v", err)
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
	if cfg.HubURL != "" {
		log.Printf("[rtd] Auto-registering node %q to Hub %s", host, cfg.HubURL)
		go hub.StartHubReporter(ctx, cfg.HubURL, cfg.Token, host, cfg.AdvertiseURL, listenPort, cfg.TLSEnabled(), clientTLS)
	}
	if cfg.Discover {
		hub.StartLANDiscovery(ctx, agg, host, listenPort, cfg.DiscoverPort, cfg.Token, cfg.TLSEnabled())
	}

	srv := server.New(cfg, mgr, watcher, agg, ruleStore, notifier)
	srv.SetClusterStateHandlers(getClusterSnap, applyClusterSnap)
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
	log.Printf("  rtd (RemoteTmux Daemon) listening on %s://%s", scheme, cfg.ListenAddr)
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
		log.Printf("  Hub aggregation: enabled (%d initial peers)", len(initialPeers))
	}
	if cfg.TokenAutoGen {
		log.Printf("  Auth Token (auto-generated): %s", cfg.Token)
	} else {
		log.Printf("  Auth Token: (configured via flag/env)")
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
	log.Printf("[rtd] Shutting down...")
	mgr.CloseAll()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpServer.Shutdown(shutdownCtx)
}

func migrateLegacyPins(st *store.Store, legacyPinsPath, originNode string) (bool, error) {
	if st == nil || legacyPinsPath == "" {
		return false, nil
	}
	snap, err := st.LoadSnapshot()
	if err != nil {
		return false, err
	}
	if snap.Version > 0 {
		return false, nil
	}
	pins, err := notify.LoadPinsFile(legacyPinsPath)
	if err != nil {
		return false, err
	}
	if len(pins) == 0 {
		return false, nil
	}
	if _, err := st.SaveSection(store.SectionPins, pins, originNode); err != nil {
		return false, err
	}
	return true, nil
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
	}
}
