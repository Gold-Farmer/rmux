//go:build !linux && !darwin

package sysinfo

import (
	"math"
	"syscall"
	"time"
)

func (c *Collector) fillPlatformMetrics(_ time.Time, m *Metrics) {
	var st syscall.Statfs_t
	if err := syscall.Statfs("/", &st); err == nil && st.Blocks > 0 {
		bsize := uint64(st.Bsize)
		total := st.Blocks * bsize
		avail := st.Bavail * bsize
		var used uint64
		if total >= avail {
			used = total - avail
		}
		m.DiskPath = "/"
		m.DiskTotalBytes = total
		m.DiskUsedBytes = used
		if total > 0 {
			pct := float64(used) / float64(total) * 100.0
			if pct < 0 {
				pct = 0
			} else if pct > 100 {
				pct = 100
			}
			m.DiskPercent = math.Round(pct*10) / 10
		}
	}
}
