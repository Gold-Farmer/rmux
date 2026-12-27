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
	CollectedAt     time.Time    `json:"collected_at"`
}

// Collector samples host CPU, memory, disk, and network usage with delta tracking
// and a short cache window so frequent /api/nodes polling stays cheap.
type Collector struct {
	mu          sync.Mutex
	minInterval time.Duration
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
	}
}

// Sample returns the latest host metrics, reusing a recent sample within minInterval.
func (c *Collector) Sample() Metrics {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := time.Now()
	if !c.lastAt.IsZero() && now.Sub(c.lastAt) < c.minInterval {
		return c.last
	}

	m := Metrics{
		CPUCores:    runtime.NumCPU(),
		OS:          runtime.GOOS,
		Arch:        runtime.GOARCH,
		CollectedAt: now,
	}
	c.fillPlatformMetrics(now, &m)
	c.last = m
	c.lastAt = now
	return m
}
