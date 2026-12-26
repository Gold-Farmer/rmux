package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Gold-Farmer/rmux/internal/config"
	"github.com/Gold-Farmer/rmux/internal/detector"
	"github.com/Gold-Farmer/rmux/internal/hub"
	"github.com/Gold-Farmer/rmux/internal/server"
	"github.com/Gold-Farmer/rmux/internal/tmux"
)

func main() {
	cfg := config.Load()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	host := cfg.NodeName
	if host == "" {
		host, _ = os.Hostname()
	}
	if host == "" {
		host = "local"
	}

	mgr := tmux.NewServerManager(cfg.TmuxBin, cfg.SocketName, cfg.SocketPath)

	ruleStore, err := detector.NewRuleStore(cfg.RulesFile)
	if err != nil {
		log.Fatalf("[rtd] load rules error: %v", err)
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
	agg := hub.NewAggregator(host, watcher, cfg.PeersFile)
	if err := agg.Start(ctx, initialPeers); err != nil {
		log.Fatalf("[rtd] start hub aggregator error: %v", err)
	}

	listenPort := hub.ParseListenPort(cfg.ListenAddr)
	if cfg.HubURL != "" {
		log.Printf("[rtd] Auto-registering node %q to Hub %s", host, cfg.HubURL)
		go hub.StartHubReporter(ctx, cfg.HubURL, cfg.Token, host, cfg.AdvertiseURL, listenPort)
	}
	if cfg.Discover {
		hub.StartLANDiscovery(ctx, agg, host, listenPort, cfg.DiscoverPort, cfg.Token)
	}

	srv := server.New(cfg, mgr, watcher, agg, ruleStore)
	httpServer := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	log.Printf("============================================================")
	log.Printf("  rtd (RemoteTmux Daemon) listening on http://%s", cfg.ListenAddr)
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
	log.Printf("  Quick URL: http://%s/?token=%s", cfg.ListenAddr, cfg.Token)
	log.Printf("============================================================")

	go func() {
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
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
