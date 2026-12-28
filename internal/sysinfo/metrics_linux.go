//go:build linux

package sysinfo

import (
	"bufio"
	"io"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func (c *Collector) fillPlatformMetrics(now time.Time, m *Metrics) {
	// CPU usage via /proc/stat delta
	if total, idle, ok := readProcStatCPU(); ok {
		if c.hasPrevCPU && total > c.prevCPUTotal {
			dTotal := float64(total - c.prevCPUTotal)
			dIdle := float64(idle - c.prevCPUIdle)
			if dTotal > 0 {
				pct := (1.0 - dIdle/dTotal) * 100.0
				m.CPUPercent = clampPercent(pct)
			}
		} else {
			m.CPUPercent = c.last.CPUPercent
		}
		c.prevCPUTotal = total
		c.prevCPUIdle = idle
		c.hasPrevCPU = true
	}

	// Load average (1m) via /proc/loadavg
	if data, err := os.ReadFile("/proc/loadavg"); err == nil {
		fields := strings.Fields(string(data))
		if len(fields) >= 1 {
			if v, err := strconv.ParseFloat(fields[0], 64); err == nil {
				m.LoadAvg1m = round1(v)
			}
		}
	}

	// Host uptime via /proc/uptime
	if data, err := os.ReadFile("/proc/uptime"); err == nil {
		fields := strings.Fields(string(data))
		if len(fields) >= 1 {
			if v, err := strconv.ParseFloat(fields[0], 64); err == nil && v >= 0 {
				m.HostUptimeSec = int64(v)
			}
		}
	}

	// Memory via /proc/meminfo
	if total, used, ok := readProcMemInfo(); ok {
		m.MemTotalBytes = total
		m.MemUsedBytes = used
		if total > 0 {
			m.MemPercent = clampPercent(float64(used) / float64(total) * 100.0)
		}
	}

	// Disks: enumerate all mounted real block/data filesystems via /proc/mounts
	disks := readLinuxDisks()
	if len(disks) > 0 {
		m.Disks = disks
		aggTotal, aggUsed, aggPct := aggregateLinuxDisks(disks)
		m.DiskPath = disks[0].MountPoint
		m.DiskTotalBytes = aggTotal
		m.DiskUsedBytes = aggUsed
		m.DiskPercent = aggPct
	} else {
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
				m.DiskPercent = clampPercent(float64(used) / float64(total) * 100.0)
			}
		}
	}

	// Network via /proc/net/dev delta (excluding loopback)
	if rx, tx, ok := readProcNetDev(); ok {
		m.NetRxTotalBytes = rx
		m.NetTxTotalBytes = tx
		if c.hasPrevNet && now.After(c.prevNetAt) {
			secs := now.Sub(c.prevNetAt).Seconds()
			if secs > 0 {
				if rx >= c.prevNetRx {
					m.NetRxBytesPerS = round1(float64(rx-c.prevNetRx) / secs)
				}
				if tx >= c.prevNetTx {
					m.NetTxBytesPerS = round1(float64(tx-c.prevNetTx) / secs)
				}
			}
		}
		c.prevNetRx = rx
		c.prevNetTx = tx
		c.prevNetAt = now
		c.hasPrevNet = true
	}
}

func parseProcStatCPULine(line string) (total, idle uint64, ok bool) {
	fields := strings.Fields(line)
	if len(fields) < 5 || fields[0] != "cpu" {
		return 0, 0, false
	}
	// Sum only the first 8 counters (user, nice, system, idle, iowait, irq, softirq, steal).
	// Fields 9 and 10 (guest, guest_nice) are already included in user and nice.
	limit := len(fields)
	if limit > 9 {
		limit = 9
	}
	for i := 1; i < limit; i++ {
		v, err := strconv.ParseUint(fields[i], 10, 64)
		if err != nil {
			continue
		}
		total += v
		// field 4 is idle, field 5 is iowait
		if i == 4 || i == 5 {
			idle += v
		}
	}
	return total, idle, total > 0
}

func readProcStatCPU() (total, idle uint64, ok bool) {
	f, err := os.Open("/proc/stat")
	if err != nil {
		return 0, 0, false
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	if !sc.Scan() {
		return 0, 0, false
	}
	return parseProcStatCPULine(sc.Text())
}

func readProcMemInfo() (total, used uint64, ok bool) {
	f, err := os.Open("/proc/meminfo")
	if err != nil {
		return 0, 0, false
	}
	defer f.Close()
	var memTotalKB, memAvailKB, memFreeKB, buffersKB, cachedKB uint64
	var hasAvail bool
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) < 2 {
			continue
		}
		val, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil {
			continue
		}
		switch fields[0] {
		case "MemTotal:":
			memTotalKB = val
		case "MemAvailable:":
			memAvailKB = val
			hasAvail = true
		case "MemFree:":
			memFreeKB = val
		case "Buffers:":
			buffersKB = val
		case "Cached:":
			cachedKB = val
		}
	}
	if memTotalKB == 0 {
		return 0, 0, false
	}
	availKB := memAvailKB
	if !hasAvail {
		availKB = memFreeKB + buffersKB + cachedKB
	}
	var usedKB uint64
	if memTotalKB >= availKB {
		usedKB = memTotalKB - availKB
	}
	return memTotalKB * 1024, usedKB * 1024, true
}

func readProcNetDev() (rx, tx uint64, ok bool) {
	f, err := os.Open("/proc/net/dev")
	if err != nil {
		return 0, 0, false
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	lineNo := 0
	for sc.Scan() {
		lineNo++
		if lineNo <= 2 {
			continue
		}
		line := strings.TrimSpace(sc.Text())
		colon := strings.IndexByte(line, ':')
		if colon < 0 {
			continue
		}
		iface := strings.TrimSpace(line[:colon])
		if iface == "lo" || iface == "" {
			continue
		}
		fields := strings.Fields(line[colon+1:])
		if len(fields) < 9 {
			continue
		}
		r, err1 := strconv.ParseUint(fields[0], 10, 64)
		t, err2 := strconv.ParseUint(fields[8], 10, 64)
		if err1 == nil && err2 == nil {
			rx += r
			tx += t
			ok = true
		}
	}
	return rx, tx, ok
}

func clampPercent(v float64) float64 {
	if v < 0 {
		return 0
	}
	if v > 100 {
		return 100
	}
	return round1(v)
}

func round1(v float64) float64 {
	return math.Round(v*10) / 10
}

var linuxPseudoFS = map[string]bool{
	"tmpfs": true, "devtmpfs": true, "proc": true, "sysfs": true,
	"cgroup": true, "cgroup2": true, "overlay": true, "squashfs": true,
	"efivarfs": true, "autofs": true, "debugfs": true, "tracefs": true,
	"securityfs": true, "pstore": true, "mqueue": true, "hugetlbfs": true,
	"fusectl": true, "configfs": true, "ramfs": true, "devpts": true,
	"nsfs": true, "rpc_pipefs": true, "binfmt_misc": true, "bpf": true,
	"selinuxfs": true, "fuse.portal": true, "fuse.gvfsd-fuse": true,
}

func isIgnoredLinuxMount(mountPoint string) bool {
	if mountPoint == "/boot" || strings.HasPrefix(mountPoint, "/boot/") {
		return true
	}
	for _, prefix := range []string{"/proc", "/sys", "/dev", "/run", "/snap"} {
		if mountPoint == prefix || strings.HasPrefix(mountPoint, prefix+"/") {
			return true
		}
	}
	return false
}

func unescapeMountPath(p string) string {
	r := strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)
	return r.Replace(p)
}

type linuxMountCandidate struct {
	device     string
	mountPoint string
	fsType     string
}

func zfsPoolName(dev string) string {
	dev = strings.TrimSpace(dev)
	if dev == "" {
		return ""
	}
	if idx := strings.IndexByte(dev, '/'); idx >= 0 {
		return dev[:idx]
	}
	return dev
}

// aggregateLinuxDisks combines per-mount metrics into host aggregate disk stats.
// Mounted ZFS datasets from the same pool share available pool space, so pool
// capacity is derived once as sum(used) + max(avail) rather than summing each
// dataset's reported total capacity.
func aggregateLinuxDisks(disks []DiskMetric) (total, used uint64, pct float64) {
	type zfsPoolAgg struct {
		used     uint64
		maxAvail uint64
	}
	pools := make(map[string]*zfsPoolAgg)
	var poolOrder []string

	for _, d := range disks {
		if strings.EqualFold(d.FSType, "zfs") {
			if pool := zfsPoolName(d.Device); pool != "" {
				pa, exists := pools[pool]
				if !exists {
					pa = &zfsPoolAgg{}
					pools[pool] = pa
					poolOrder = append(poolOrder, pool)
				}
				pa.used += d.UsedBytes
				var avail uint64
				if d.TotalBytes > d.UsedBytes {
					avail = d.TotalBytes - d.UsedBytes
				}
				if avail > pa.maxAvail {
					pa.maxAvail = avail
				}
				continue
			}
		}
		total += d.TotalBytes
		used += d.UsedBytes
	}

	for _, pool := range poolOrder {
		pa := pools[pool]
		used += pa.used
		total += pa.used + pa.maxAvail
	}
	if total > 0 {
		pct = clampPercent(float64(used) / float64(total) * 100.0)
	}
	return total, used, pct
}

func isLinuxDataMountSource(dev, fsType string) bool {
	if dev == "" || dev == "none" {
		return false
	}
	if strings.HasPrefix(dev, "/") || strings.Contains(dev, ":") {
		return true
	}
	return fsType == "zfs"
}

func parseLinuxMountCandidates(r io.Reader) []linuxMountCandidate {
	// Deduplicate by device, keeping the shortest mount point (avoid double-counting bind mounts).
	byDev := make(map[string]linuxMountCandidate)

	sc := bufio.NewScanner(r)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) < 3 {
			continue
		}
		dev := fields[0]
		mp := unescapeMountPath(fields[1])
		fsType := fields[2]
		if linuxPseudoFS[fsType] || isIgnoredLinuxMount(mp) || !isLinuxDataMountSource(dev, fsType) {
			continue
		}
		if prev, exists := byDev[dev]; !exists || len(mp) < len(prev.mountPoint) {
			byDev[dev] = linuxMountCandidate{device: dev, mountPoint: mp, fsType: fsType}
		}
	}

	out := make([]linuxMountCandidate, 0, len(byDev))
	for _, c := range byDev {
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].mountPoint == "/" {
			return true
		}
		if out[j].mountPoint == "/" {
			return false
		}
		return out[i].mountPoint < out[j].mountPoint
	})
	return out
}

func readLinuxDisks() []DiskMetric {
	f, err := os.Open("/proc/mounts")
	if err != nil {
		return nil
	}
	defer f.Close()

	candidates := parseLinuxMountCandidates(f)
	out := make([]DiskMetric, 0, len(candidates))
	for _, c := range candidates {
		var st syscall.Statfs_t
		if err := syscall.Statfs(c.mountPoint, &st); err != nil || st.Blocks == 0 {
			continue
		}
		bsize := uint64(st.Bsize)
		total := st.Blocks * bsize
		avail := st.Bavail * bsize
		var used uint64
		if total >= avail {
			used = total - avail
		}
		out = append(out, DiskMetric{
			Device:     c.device,
			MountPoint: c.mountPoint,
			FSType:     c.fsType,
			TotalBytes: total,
			UsedBytes:  used,
			Percent:    clampPercent(float64(used) / float64(total) * 100.0),
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].MountPoint == "/" {
			return true
		}
		if out[j].MountPoint == "/" {
			return false
		}
		return out[i].MountPoint < out[j].MountPoint
	})
	return out
}
