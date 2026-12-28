package hub

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/Gold-Farmer/rmux/internal/sysinfo"
)

// ResourceMonitorConfig configures stateless host resource exhaustion alerts
// across the local node and all connected remote peers.
type ResourceMonitorConfig struct {
	CheckInterval  time.Duration // <= 0 disables background polling
	Cooldown       time.Duration // minimum interval between repeated alerts for the same resource
	MemPercent     float64       // <= 0 disables memory alerts
	DiskPercent    float64       // <= 0 disables disk alerts
	CPUPercent     float64       // <= 0 disables CPU alerts
	CPUConsecutive int           // consecutive high-CPU samples required before alerting
	Hysteresis     float64       // percentage points below threshold required to clear active alert
}

// DefaultResourceMonitorConfig returns conservative defaults that catch real exhaustion
// without spamming on brief compile spikes.
func DefaultResourceMonitorConfig() ResourceMonitorConfig {
	return ResourceMonitorConfig{
		CheckInterval:  30 * time.Second,
		Cooldown:       15 * time.Minute,
		MemPercent:     90,
		DiskPercent:    90,
		CPUPercent:     95,
		CPUConsecutive: 2,
		Hysteresis:     5,
	}
}

type resourceAlertState struct {
	active      bool
	consecHigh  int
	lastAlertAt time.Time
}

// SetResourceMonitorConfig updates the resource exhaustion monitoring configuration.
func (a *Aggregator) SetResourceMonitorConfig(cfg ResourceMonitorConfig) {
	if cfg.Cooldown <= 0 {
		cfg.Cooldown = 15 * time.Minute
	}
	if cfg.CPUConsecutive <= 0 {
		cfg.CPUConsecutive = 2
	}
	if cfg.Hysteresis < 0 {
		cfg.Hysteresis = 0
	}
	a.mu.Lock()
	a.resourceCfg = cfg
	a.mu.Unlock()
}

func (a *Aggregator) getResourceMonitorConfig() ResourceMonitorConfig {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.resourceCfg
}

func (a *Aggregator) runResourceMonitor(ctx context.Context) {
	cfg := a.getResourceMonitorConfig()
	if cfg.CheckInterval <= 0 {
		return
	}
	ticker := time.NewTicker(cfg.CheckInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			a.checkAllNodeResources(ctx, time.Now())
		}
	}
}

func (a *Aggregator) checkAllNodeResources(ctx context.Context, now time.Time) {
	cfg := a.getResourceMonitorConfig()
	if cfg.MemPercent <= 0 && cfg.DiskPercent <= 0 && cfg.CPUPercent <= 0 {
		return
	}

	activeNodes := map[string]struct{}{
		a.localName: {},
	}

	// 1. Check local host metrics and broadcast immediately
	localMetrics := a.LocalMetrics()
	localEvents := a.evaluateNodeMetrics(a.localName, localMetrics, cfg, now)
	for _, ev := range localEvents {
		a.broadcast(ev)
	}

	// 2. Snapshot connected peers and fetch their latest metrics concurrently with bounded concurrency
	type peerTarget struct {
		name string
		rt   *peerRuntime
		cfg  PeerConfig
	}
	a.mu.RLock()
	targets := make([]peerTarget, 0, len(a.peers))
	for name, rt := range a.peers {
		if !rt.connected {
			continue
		}
		activeNodes[name] = struct{}{}
		targets = append(targets, peerTarget{name: name, rt: rt, cfg: rt.cfg})
	}
	a.mu.RUnlock()

	if len(targets) > 0 {
		const maxConcurrentMetricFetches = 8
		sem := make(chan struct{}, maxConcurrentMetricFetches)
		var wg sync.WaitGroup

		for _, t := range targets {
			if ctx.Err() != nil {
				break
			}
			wg.Add(1)
			go func(t peerTarget) {
				defer wg.Done()
				select {
				case sem <- struct{}{}:
					defer func() { <-sem }()
				case <-ctx.Done():
					return
				}

				reqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				defer cancel()
				m, err := a.fetchPeerMetrics(reqCtx, t.cfg.BaseURL, t.cfg.Token)
				if err != nil {
					a.mu.Lock()
					if cur, ok := a.peers[t.name]; ok && cur == t.rt {
						if cur.metrics != nil {
							cur.metricsStale = true
						}
						cur.metricsError = err.Error()
					}
					a.mu.Unlock()
					return
				}
				mc := m
				a.mu.Lock()
				if cur, ok := a.peers[t.name]; ok && cur == t.rt {
					cur.metrics = &mc
					cur.metricsAt = time.Now()
					cur.metricsStale = false
					cur.metricsError = ""
				}
				a.mu.Unlock()

				evalNow := time.Now()
				peerEvents := a.evaluateNodeMetrics(t.name, m, cfg, evalNow)
				for _, ev := range peerEvents {
					a.broadcast(ev)
				}
			}(t)
		}
		wg.Wait()
	}

	a.pruneResourceStates(activeNodes)
}

func (a *Aggregator) evaluateNodeMetrics(nodeName string, m sysinfo.Metrics, cfg ResourceMonitorConfig, now time.Time) []HubEvent {
	a.mu.Lock()
	defer a.mu.Unlock()

	if a.resourceStates == nil {
		a.resourceStates = make(map[string]*resourceAlertState)
	}

	var out []HubEvent
	prefix := nodeName + "::"

	// Memory check
	if cfg.MemPercent > 0 && m.MemTotalBytes > 0 {
		key := prefix + "mem"
		if a.trackThresholdLocked(key, m.MemPercent, cfg.MemPercent, cfg.Hysteresis, 1, cfg.Cooldown, now) {
			out = append(out, HubEvent{
				Type:      "node_alert",
				EventID:   newHubEventID(),
				Timestamp: now,
				Node:      nodeName,
				Title:     fmt.Sprintf("内存即将耗尽: %s (%.1f%%)", nodeName, m.MemPercent),
				Reason:    "节点内存占用超过阈值",
				Message: fmt.Sprintf(
					"节点 %s 内存使用率达到 %.1f%%（%s / %s，阈值 %.0f%%）",
					nodeName, m.MemPercent, formatBytes(m.MemUsedBytes), formatBytes(m.MemTotalBytes), cfg.MemPercent,
				),
			})
		}
	}

	// Disk check (per mounted disk if available, else root disk summary)
	if cfg.DiskPercent > 0 {
		seenDiskKeys := make(map[string]struct{})
		if len(m.Disks) > 0 {
			for _, d := range m.Disks {
				if d.TotalBytes == 0 {
					continue
				}
				mount := d.MountPoint
				if mount == "" {
					mount = "/"
				}
				key := prefix + "disk:" + mount
				seenDiskKeys[key] = struct{}{}
				if a.trackThresholdLocked(key, d.Percent, cfg.DiskPercent, cfg.Hysteresis, 1, cfg.Cooldown, now) {
					out = append(out, HubEvent{
						Type:      "node_alert",
						EventID:   newHubEventID(),
						Timestamp: now,
						Node:      nodeName,
						Title:     fmt.Sprintf("磁盘空间不足: %s %s (%.1f%%)", nodeName, mount, d.Percent),
						Reason:    "节点磁盘占用超过阈值",
						Message: fmt.Sprintf(
							"节点 %s 挂载点 %s 使用率达到 %.1f%%（%s / %s，阈值 %.0f%%）",
							nodeName, mount, d.Percent, formatBytes(d.UsedBytes), formatBytes(d.TotalBytes), cfg.DiskPercent,
						),
					})
				}
			}
		} else if m.DiskTotalBytes > 0 {
			mount := m.DiskPath
			if mount == "" {
				mount = "/"
			}
			key := prefix + "disk:" + mount
			seenDiskKeys[key] = struct{}{}
			if a.trackThresholdLocked(key, m.DiskPercent, cfg.DiskPercent, cfg.Hysteresis, 1, cfg.Cooldown, now) {
				out = append(out, HubEvent{
					Type:      "node_alert",
					EventID:   newHubEventID(),
					Timestamp: now,
					Node:      nodeName,
					Title:     fmt.Sprintf("磁盘空间不足: %s %s (%.1f%%)", nodeName, mount, m.DiskPercent),
					Reason:    "节点磁盘占用超过阈值",
					Message: fmt.Sprintf(
						"节点 %s 挂载点 %s 使用率达到 %.1f%%（%s / %s，阈值 %.0f%%）",
						nodeName, mount, m.DiskPercent, formatBytes(m.DiskUsedBytes), formatBytes(m.DiskTotalBytes), cfg.DiskPercent,
					),
				})
			}
		}
		// Prune unmounted disk keys for this node
		diskPrefix := prefix + "disk:"
		for k := range a.resourceStates {
			if strings.HasPrefix(k, diskPrefix) {
				if _, ok := seenDiskKeys[k]; !ok {
					delete(a.resourceStates, k)
				}
			}
		}
	}

	// Sustained CPU check
	if cfg.CPUPercent > 0 {
		key := prefix + "cpu"
		consec := cfg.CPUConsecutive
		if consec <= 0 {
			consec = 2
		}
		if a.trackThresholdLocked(key, m.CPUPercent, cfg.CPUPercent, cfg.Hysteresis, consec, cfg.Cooldown, now) {
			out = append(out, HubEvent{
				Type:      "node_alert",
				EventID:   newHubEventID(),
				Timestamp: now,
				Node:      nodeName,
				Title:     fmt.Sprintf("CPU 持续满载: %s (%.1f%%)", nodeName, m.CPUPercent),
				Reason:    "节点 CPU 持续高负载",
				Message: fmt.Sprintf(
					"节点 %s CPU 使用率持续达到 %.1f%%（%d 核，load1m=%.2f，阈值 %.0f%%）",
					nodeName, m.CPUPercent, m.CPUCores, m.LoadAvg1m, cfg.CPUPercent,
				),
			})
		}
	}

	return out
}

func (a *Aggregator) trackThresholdLocked(
	key string,
	value float64,
	threshold float64,
	hysteresis float64,
	requiredConsecutive int,
	cooldown time.Duration,
	now time.Time,
) bool {
	st := a.resourceStates[key]
	if st == nil {
		st = &resourceAlertState{}
		a.resourceStates[key] = st
	}
	recoverAt := threshold - hysteresis
	if recoverAt < 0 {
		recoverAt = 0
	}

	if value >= threshold {
		st.consecHigh++
		if st.consecHigh < requiredConsecutive {
			return false
		}
		if !st.active || st.lastAlertAt.IsZero() || now.Sub(st.lastAlertAt) >= cooldown {
			st.active = true
			st.lastAlertAt = now
			return true
		}
		return false
	}

	st.consecHigh = 0
	if value < recoverAt {
		st.active = false
	}
	return false
}

func (a *Aggregator) pruneResourceStates(activeNodes map[string]struct{}) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for key := range a.resourceStates {
		idx := strings.Index(key, "::")
		if idx <= 0 {
			delete(a.resourceStates, key)
			continue
		}
		node := key[:idx]
		if _, ok := activeNodes[node]; !ok {
			delete(a.resourceStates, key)
		}
	}
}

func formatBytes(b uint64) string {
	const (
		kb = 1024.0
		mb = kb * 1024
		gb = mb * 1024
		tb = gb * 1024
	)
	fb := float64(b)
	switch {
	case fb >= tb:
		return fmt.Sprintf("%.1f TiB", fb/tb)
	case fb >= gb:
		return fmt.Sprintf("%.1f GiB", fb/gb)
	case fb >= mb:
		return fmt.Sprintf("%.1f MiB", fb/mb)
	case fb >= kb:
		return fmt.Sprintf("%.1f KiB", fb/kb)
	default:
		return fmt.Sprintf("%d B", b)
	}
}
