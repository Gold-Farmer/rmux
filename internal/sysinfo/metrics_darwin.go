//go:build darwin

package sysinfo

import (
	"context"
	"math"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func runCmdQuick(timeout time.Duration, name string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	out, err := exec.CommandContext(ctx, name, args...).Output()
	return string(out), err
}

func darwinFSTypeFromStatfs(buf [16]int8) string {
	b := make([]byte, 0, len(buf))
	for _, c := range buf {
		if c == 0 {
			break
		}
		b = append(b, byte(c))
	}
	return strings.ToLower(string(b))
}

func (c *Collector) fillPlatformMetrics(now time.Time, m *Metrics) {
	// Load average (1m)
	if out, err := runCmdQuick(500*time.Millisecond, "sysctl", "-n", "vm.loadavg"); err == nil {
		if load1, ok := parseDarwinLoadAvg(out); ok {
			m.LoadAvg1m = load1
		}
	}

	// Host uptime via `sysctl -n kern.boottime`
	if out, err := runCmdQuick(500*time.Millisecond, "sysctl", "-n", "kern.boottime"); err == nil {
		if bootSec, ok := parseDarwinBootTime(out); ok {
			if up := now.Unix() - bootSec; up >= 0 {
				m.HostUptimeSec = up
			}
		}
	}

	// CPU usage via `top -l 1 -n 0`
	if out, err := runCmdQuick(1500*time.Millisecond, "top", "-l", "1", "-n", "0"); err == nil {
		if pct, ok := parseDarwinTopCPU(out); ok {
			m.CPUPercent = pct
		}
	}

	// Total memory via `sysctl -n hw.memsize` + used memory via `vm_stat`
	if out, err := runCmdQuick(500*time.Millisecond, "sysctl", "-n", "hw.memsize"); err == nil {
		if total, err := strconv.ParseUint(strings.TrimSpace(out), 10, 64); err == nil && total > 0 {
			m.MemTotalBytes = total
			if vmOut, err := runCmdQuick(500*time.Millisecond, "vm_stat"); err == nil {
				if used, ok := parseDarwinVMStat(vmOut); ok {
					if used > total {
						used = total
					}
					m.MemUsedBytes = used
					m.MemPercent = clampPct(float64(used) / float64(total) * 100.0)
				}
			}
		}
	}

	// Disks via `df -kP` (covers "/", "/System/Volumes/Data", and "/Volumes/*"), fallback to statfs("/")
	if out, err := runCmdQuick(500*time.Millisecond, "df", "-kP"); err == nil {
		if disks := parseDarwinDF(out); len(disks) > 0 {
			for i := range disks {
				var st syscall.Statfs_t
				if err := syscall.Statfs(disks[i].MountPoint, &st); err == nil {
					disks[i].FSType = darwinFSTypeFromStatfs(st.Fstypename)
				}
			}
			m.Disks = disks
			aggPath, aggTotal, aggUsed, aggPct := aggregateDarwinDisks(disks)
			m.DiskPath = aggPath
			m.DiskTotalBytes = aggTotal
			m.DiskUsedBytes = aggUsed
			m.DiskPercent = aggPct
		}
	}
	if len(m.Disks) == 0 {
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
				m.DiskPercent = clampPct(float64(used) / float64(total) * 100.0)
			}
		}
	}

	// Network throughput via `netstat -ibn` delta
	if out, err := runCmdQuick(500*time.Millisecond, "netstat", "-ibn"); err == nil {
		if rx, tx, ok := parseDarwinNetstat(out); ok {
			m.NetRxTotalBytes = rx
			m.NetTxTotalBytes = tx
			if c.hasPrevNet && now.After(c.prevNetAt) {
				secs := now.Sub(c.prevNetAt).Seconds()
				if secs > 0 {
					if rx >= c.prevNetRx {
						m.NetRxBytesPerS = math.Round(float64(rx-c.prevNetRx)/secs*10) / 10
					}
					if tx >= c.prevNetTx {
						m.NetTxBytesPerS = math.Round(float64(tx-c.prevNetTx)/secs*10) / 10
					}
				}
			}
			c.prevNetRx = rx
			c.prevNetTx = tx
			c.prevNetAt = now
			c.hasPrevNet = true
		}
	}
}
