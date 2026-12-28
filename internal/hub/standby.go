package hub

import (
	"context"
	"log"
	"sync"
	"time"
)

const defaultStandbyIdle = 5 * time.Minute

// SetStandbyMode enables or disables on-demand Standby Hub mode.
// When enabled, the node keeps its peer list ready without dialing peer WebSockets
// or polling remote metrics until a user client connects or issues a Hub API request,
// and returns to standby after idleTimeout with no active user clients.
func (a *Aggregator) SetStandbyMode(enabled bool, idleTimeout time.Duration) {
	if idleTimeout <= 0 {
		idleTimeout = defaultStandbyIdle
	}
	a.mu.Lock()
	a.standbyEnabled = enabled
	a.standbyIdle = idleTimeout
	if !enabled {
		a.hubActive = true
	} else {
		a.hubActive = false
	}
	a.mu.Unlock()
}

// HubMode returns "standby" when standby mode is enabled and currently idle, or "active" otherwise.
func (a *Aggregator) HubMode() string {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.standbyEnabled && !a.hubActive {
		return "standby"
	}
	return "active"
}

// IsHubActive reports whether outgoing peer aggregation and remote monitoring are currently running.
func (a *Aggregator) IsHubActive() bool {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return !a.standbyEnabled || a.hubActive
}

// TouchActivity records a user-facing Hub API request and activates a standby Hub immediately.
func (a *Aggregator) TouchActivity() {
	a.mu.Lock()
	a.lastActivity = time.Now()
	if a.standbyEnabled && !a.hubActive {
		a.activateLocked()
	}
	a.mu.Unlock()
}

// EnsureActiveAndSync wakes the hub if standby is enabled, and waits for initial peer synchronization.
func (a *Aggregator) EnsureActiveAndSync(ctx context.Context, maxWait time.Duration) {
	a.mu.Lock()
	a.lastActivity = time.Now()
	if a.standbyEnabled && !a.hubActive {
		a.activateLocked()
	}
	doneCh := a.initialSyncDone
	a.mu.Unlock()

	if doneCh == nil {
		return
	}

	if maxWait <= 0 {
		maxWait = 2 * time.Second
	}

	timer := time.NewTimer(maxWait)
	defer timer.Stop()

	select {
	case <-doneCh:
	case <-ctx.Done():
	case <-timer.C:
	}
}

// AcquireClient registers an active long-lived user client stream (e.g. /ws/events, /ws/alerts,
// /api/alerts/stream, /ws/terminal), activating a standby Hub immediately. Callers must invoke
// the returned release function when the stream closes.
func (a *Aggregator) AcquireClient() func() {
	a.mu.Lock()
	a.activeClients++
	a.lastActivity = time.Now()
	if a.standbyEnabled && !a.hubActive {
		a.activateLocked()
	}
	a.mu.Unlock()

	released := false
	return func() {
		a.mu.Lock()
		if !released {
			released = true
			if a.activeClients > 0 {
				a.activeClients--
			}
			a.lastActivity = time.Now()
		}
		a.mu.Unlock()
	}
}

func (a *Aggregator) activateLocked() {
	if a.hubActive {
		return
	}
	parentCtx := a.ctx
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	if parentCtx.Err() != nil {
		return
	}
	activeCtx, cancel := context.WithCancel(parentCtx)
	a.activeCtx = activeCtx
	a.activeCancel = cancel
	a.hubActive = true

	peersToStart := make([]*peerRuntime, 0, len(a.peers))
	for _, rt := range a.peers {
		if rt.cancel != nil {
			continue
		}
		peersToStart = append(peersToStart, rt)
	}

	doneCh := make(chan struct{})
	a.initialSyncDone = doneCh
	a.initialSyncPending = len(peersToStart)
	if len(peersToStart) == 0 {
		close(doneCh)
	}

	started := 0
	for _, rt := range peersToStart {
		peerCtx, peerCancel := context.WithCancel(activeCtx)
		rt.cancel = peerCancel
		rt.lastError = ""
		started++

		var syncOnce sync.Once
		syncDone := func() {
			syncOnce.Do(func() {
				a.mu.Lock()
				done := a.initialSyncDone == doneCh
				if done && a.initialSyncPending > 0 {
					a.initialSyncPending--
					if a.initialSyncPending == 0 {
						close(doneCh)
					}
				}
				a.mu.Unlock()
			})
		}
		rt.syncDone = syncDone

		go func(pCtx context.Context, r *peerRuntime, done func()) {
			if done != nil {
				defer done()
			}
			a.runPeerLoop(pCtx, r)
		}(peerCtx, rt, syncDone)
	}
	go a.runResourceMonitor(activeCtx)
	log.Printf("[hub] standby -> active (peers=%d)", started)
}

func (a *Aggregator) deactivateLocked(now time.Time) {
	if !a.standbyEnabled || !a.hubActive {
		return
	}
	if a.activeClients > 0 {
		return
	}
	idle := a.standbyIdle
	if idle <= 0 {
		idle = defaultStandbyIdle
	}
	if !a.lastActivity.IsZero() && now.Sub(a.lastActivity) < idle {
		return
	}
	if a.initialSyncDone != nil {
		select {
		case <-a.initialSyncDone:
		default:
			close(a.initialSyncDone)
		}
		a.initialSyncDone = nil
	}
	a.initialSyncPending = 0
	if a.activeCancel != nil {
		a.activeCancel()
		a.activeCancel = nil
	}
	a.activeCtx = nil
	a.hubActive = false
	for _, rt := range a.peers {
		if rt.cancel != nil {
			rt.cancel()
			rt.cancel = nil
		}
		rt.connected = false
		rt.panes = nil
		rt.lastError = ""
		rt.syncDone = nil
	}
	a.resourceStates = make(map[string]*resourceAlertState)
	log.Printf("[hub] active -> standby (idle for %s)", idle)
}

func (a *Aggregator) runStandbyWatchdog(ctx context.Context) {
	a.mu.RLock()
	enabled := a.standbyEnabled
	idle := a.standbyIdle
	a.mu.RUnlock()
	if !enabled {
		return
	}
	checkEvery := idle / 4
	if checkEvery < 50*time.Millisecond {
		checkEvery = 50 * time.Millisecond
	}
	if checkEvery > 15*time.Second {
		checkEvery = 15 * time.Second
	}
	ticker := time.NewTicker(checkEvery)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			a.mu.Lock()
			a.deactivateLocked(now)
			a.mu.Unlock()
		}
	}
}
