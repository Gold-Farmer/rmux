package sysinfo

import (
	"runtime"
	"sync"
	"time"
)

// DiskMetric represents usage of a single mounted physical/data filesystem.
type DiskMetric struct {
	Device     string  `json:"device,omitempty"`
	MountPoint string  `json:"mount_point"`
	FSType     string  `json:"fs_type,omitempty"`
	TotalBytes uint64  `json:"total_bytes"`
	UsedBytes  uint64  `json:"used_bytes"`
	Percent    float64 `json:"percent"`
}

// Metrics is a lightweight point-in-time snapshot of host resource usage.
type Metrics struct {
	CPUPercent      float64      `json:"cpu_percent"`
	CPUCores        int          `json:"cpu_cores"`
	LoadAvg1m       float64      `json:"load_avg_1m,omitempty"`
	MemTotalBytes   uint64       `json:"mem_total_bytes"`
	MemUsedBytes    uint64       `json:"mem_used_bytes"`
	MemPercent      float64      `json:"mem_percent"`
	DiskPath        string       `json:"disk_path,omitempty"`
	DiskTotalBytes  uint64       `json:"disk_total_bytes"`
	DiskUsedBytes   uint64       `json:"disk_used_bytes"`
	DiskPercent     float64      `json:"disk_percent"`
	Disks           []DiskMetric `json:"disks,omitempty"`
	NetRxBytesPerS  float64      `json:"net_rx_bytes_per_sec"`
	NetTxBytesPerS  float64      `json:"net_tx_bytes_per_sec"`
	NetRxTotalBytes uint64       `json:"net_rx_total_bytes"`
	NetTxTotalBytes uint64       `json:"net_tx_total_bytes"`
	OS              string       `json:"os"`
	Arch            string       `json:"arch"`
	Version         string       `json:"version,omitempty"`
	HostUptimeSec   int64        `json:"host_uptime_sec,omitempty"`
	DaemonUptimeSec int64        `json:"daemon_uptime_sec,omitempty"`
	CollectedAt     time.Time    `json:"collected_at"`
}

// Collector samples host CPU, memory, disk, and network usage with delta tracking
// and a short cache window so frequent /api/nodes polling stays cheap.
type Collector struct {
	mu          sync.Mutex
	minInterval time.Duration
	startedAt   time.Time
	version     string
	lastAt      time.Time
	last        Metrics

	hasPrevCPU   bool
	prevCPUTotal uint64
	prevCPUIdle  uint64

	hasPrevNet bool
	prevNetAt  time.Time
	prevNetRx  uint64
	prevNetTx  uint64
}

func NewCollector() *Collector {
	return &Collector{
		minInterval: 2 * time.Second,
		startedAt:   time.Now(),
	}
}

// SetVersion records the daemon build version included in sampled metrics.
func (c *Collector) SetVersion(v string) {
	c.mu.Lock()
	c.version = v
	c.mu.Unlock()
}

// DaemonUptimeSec returns how many seconds this daemon process has been running.
func (c *Collector) DaemonUptimeSec() int64 {
	c.mu.Lock()
	started := c.startedAt
	c.mu.Unlock()
	if started.IsZero() {
		return 0
	}
	if sec := int64(time.Since(started).Seconds()); sec >= 0 {
		return sec
	}
	return 0
}

// Sample returns the latest host metrics, reusing a recent sample within minInterval.
func (c *Collector) Sample() Metrics {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := time.Now()
	daemonUp := int64(0)
	if !c.startedAt.IsZero() {
		if sec := int64(now.Sub(c.startedAt).Seconds()); sec >= 0 {
			daemonUp = sec
		}
	}
	if !c.lastAt.IsZero() && now.Sub(c.lastAt) < c.minInterval {
		out := c.last
		out.Version = c.version
		out.DaemonUptimeSec = daemonUp
		return out
	}

	m := Metrics{
		CPUCores:        runtime.NumCPU(),
		OS:              runtime.GOOS,
		Arch:            runtime.GOARCH,
		Version:         c.version,
		DaemonUptimeSec: daemonUp,
		CollectedAt:     now,
	}
	c.fillPlatformMetrics(now, &m)
	c.last = m
	c.lastAt = now
	return m
}
