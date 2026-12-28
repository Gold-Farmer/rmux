package sysinfo

import (
	"math"
	"sort"
	"strconv"
	"strings"
)

func clampPct(v float64) float64 {
	if v < 0 {
		return 0
	}
	if v > 100 {
		return 100
	}
	return math.Round(v*10) / 10
}

// parseDarwinLoadAvg parses `sysctl -n vm.loadavg` output such as "{ 1.85 1.72 1.60 }".
func parseDarwinLoadAvg(out string) (float64, bool) {
	cleaned := strings.TrimSpace(strings.Trim(strings.TrimSpace(out), "{}"))
	fields := strings.Fields(cleaned)
	if len(fields) == 0 {
		return 0, false
	}
	v, err := strconv.ParseFloat(fields[0], 64)
	if err != nil {
		return 0, false
	}
	return math.Round(v*10) / 10, true
}

// parseDarwinBootTime parses `sysctl -n kern.boottime` output like "{ sec = 1735000000, usec = 123456 } ...".
func parseDarwinBootTime(out string) (int64, bool) {
	idx := strings.Index(out, "sec =")
	if idx < 0 {
		return 0, false
	}
	rest := strings.TrimSpace(out[idx+len("sec ="):])
	end := strings.IndexAny(rest, ",} \t\r\n")
	if end >= 0 {
		rest = rest[:end]
	}
	v, err := strconv.ParseInt(rest, 10, 64)
	if err != nil || v <= 0 {
		return 0, false
	}
	return v, true
}

// parseDarwinTopCPU parses `top -l 1 -n 0` output for the "CPU usage:" line,
// e.g. "CPU usage: 12.34% user, 5.67% sys, 81.99% idle".
func parseDarwinTopCPU(out string) (float64, bool) {
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "CPU usage:") {
			continue
		}
		rest := strings.TrimPrefix(line, "CPU usage:")
		var userPct, sysPct, idlePct float64
		var hasIdle, hasUserSys bool
		for _, part := range strings.Split(rest, ",") {
			fields := strings.Fields(strings.TrimSpace(part))
			if len(fields) < 2 {
				continue
			}
			valStr := strings.TrimSuffix(fields[0], "%")
			v, err := strconv.ParseFloat(valStr, 64)
			if err != nil {
				continue
			}
			label := strings.ToLower(fields[1])
			switch label {
			case "idle":
				idlePct = v
				hasIdle = true
			case "user":
				userPct = v
				hasUserSys = true
			case "sys":
				sysPct = v
				hasUserSys = true
			}
		}
		if hasIdle {
			return clampPct(100.0 - idlePct), true
		}
		if hasUserSys {
			return clampPct(userPct + sysPct), true
		}
	}
	return 0, false
}

// parseDarwinVMStat parses `vm_stat` output and returns used memory bytes
// (active + wired + occupied by compressor) using the reported page size.
func parseDarwinVMStat(out string) (usedBytes uint64, ok bool) {
	var pageSize uint64 = 4096
	var active, wired, compressed uint64
	var found bool

	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		if strings.Contains(line, "page size of") {
			idx := strings.Index(line, "page size of")
			rest := strings.Fields(line[idx+len("page size of"):])
			if len(rest) > 0 {
				if ps, err := strconv.ParseUint(rest[0], 10, 64); err == nil && ps > 0 {
					pageSize = ps
				}
			}
			continue
		}
		colon := strings.IndexByte(line, ':')
		if colon < 0 {
			continue
		}
		key := strings.TrimSpace(line[:colon])
		valStr := strings.TrimSuffix(strings.TrimSpace(line[colon+1:]), ".")
		val, err := strconv.ParseUint(valStr, 10, 64)
		if err != nil {
			continue
		}
		switch key {
		case "Pages active":
			active = val
			found = true
		case "Pages wired down":
			wired = val
			found = true
		case "Pages occupied by compressor":
			compressed = val
			found = true
		}
	}
	if !found {
		return 0, false
	}
	return (active + wired + compressed) * pageSize, true
}

// parseDarwinNetstat parses `netstat -ibn` output, summing Ibytes and Obytes across
// non-loopback Link# interface rows (deduplicated by interface name).
func parseDarwinNetstat(out string) (rx, tx uint64, ok bool) {
	lines := strings.Split(out, "\n")
	if len(lines) < 2 {
		return 0, 0, false
	}
	header := strings.Fields(lines[0])
	ibytesIdx, obytesIdx := -1, -1
	for i, h := range header {
		switch h {
		case "Ibytes":
			ibytesIdx = i
		case "Obytes":
			obytesIdx = i
		}
	}
	if ibytesIdx < 0 || obytesIdx < 0 {
		return 0, 0, false
	}

	seen := make(map[string]struct{})
	for _, line := range lines[1:] {
		fields := strings.Fields(line)
		if len(fields) < 4 {
			continue
		}
		iface := strings.TrimSuffix(fields[0], "*")
		if iface == "" || strings.HasPrefix(iface, "lo") {
			continue
		}
		// Only count Link# rows (one physical counter row per interface)
		if !strings.HasPrefix(fields[2], "<Link#") {
			continue
		}
		if _, dup := seen[iface]; dup {
			continue
		}
		// Note: Link# rows may omit the Address column (when no MAC), shifting trailing fields left by 1.
		// Measure from the end relative to header length so Ibytes/Obytes always align.
		offset := len(fields) - len(header)
		ri := ibytesIdx + offset
		ti := obytesIdx + offset
		if ri < 0 || ri >= len(fields) || ti < 0 || ti >= len(fields) {
			continue
		}
		r, err1 := strconv.ParseUint(fields[ri], 10, 64)
		t, err2 := strconv.ParseUint(fields[ti], 10, 64)
		if err1 != nil || err2 != nil {
			continue
		}
		seen[iface] = struct{}{}
		rx += r
		tx += t
		ok = true
	}
	return rx, tx, ok
}

// parseDarwinDF parses `df -kP` output on macOS, returning real mounted volumes
// (keeping "/", "/System/Volumes/Data", and "/Volumes/*", deduplicating by device).
func parseDarwinDF(out string) []DiskMetric {
	lines := strings.Split(out, "\n")
	if len(lines) < 2 {
		return nil
	}
	seenDev := make(map[string]struct{})
	var disks []DiskMetric
	for _, line := range lines[1:] {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 6 {
			continue
		}
		dev := fields[0]
		if !strings.HasPrefix(dev, "/dev/") {
			continue
		}
		// Mount point may contain spaces (everything from column 5 onward).
		mp := strings.Join(fields[5:], " ")
		if mp != "/" && mp != "/System/Volumes/Data" && !strings.HasPrefix(mp, "/Volumes/") {
			continue
		}
		if _, dup := seenDev[dev]; dup {
			continue
		}
		totalKB, err1 := strconv.ParseUint(fields[1], 10, 64)
		usedKB, err2 := strconv.ParseUint(fields[2], 10, 64)
		availKB, err3 := strconv.ParseUint(fields[3], 10, 64)
		if err1 != nil || err2 != nil || err3 != nil || totalKB == 0 {
			continue
		}
		seenDev[dev] = struct{}{}
		total := totalKB * 1024
		// Match df usage against usable capacity (used + avail) when APFS shares container space
		denom := (usedKB + availKB) * 1024
		used := usedKB * 1024
		if denom == 0 {
			denom = total
		}
		disks = append(disks, DiskMetric{
			Device:     dev,
			MountPoint: mp,
			TotalBytes: total,
			UsedBytes:  used,
			Percent:    clampPct(float64(used) / float64(denom) * 100.0),
		})
	}
	sort.Slice(disks, func(i, j int) bool {
		rank := func(mp string) int {
			switch mp {
			case "/":
				return 0
			case "/System/Volumes/Data":
				return 1
			default:
				return 2
			}
		}
		ri, rj := rank(disks[i].MountPoint), rank(disks[j].MountPoint)
		if ri != rj {
			return ri < rj
		}
		return disks[i].MountPoint < disks[j].MountPoint
	})
	return disks
}

// darwinAPFSContainer returns the base disk device (e.g. "/dev/disk3" for
// "/dev/disk3s1s1" or "/dev/disk3s5") so sibling APFS volumes sharing one
// container capacity are not double-counted in aggregate totals.
func darwinAPFSContainer(dev string) (string, bool) {
	if !strings.HasPrefix(dev, "/dev/disk") {
		return "", false
	}
	rest := strings.TrimPrefix(dev, "/dev/disk")
	i := 0
	for i < len(rest) && rest[i] >= '0' && rest[i] <= '9' {
		i++
	}
	if i == 0 || i >= len(rest) || rest[i] != 's' {
		return "", false
	}
	return "/dev/disk" + rest[:i], true
}

// aggregateDarwinDisks combines per-volume metrics into host aggregate disk
// stats without double-counting shared APFS container capacity (such as "/"
// and "/System/Volumes/Data" on macOS).
func aggregateDarwinDisks(disks []DiskMetric) (path string, totalBytes, usedBytes uint64, percent float64) {
	if len(disks) == 0 {
		return "", 0, 0, 0
	}
	type containerKey struct {
		base  string
		total uint64
	}
	type containerAgg struct {
		total uint64
		used  uint64
	}
	containers := make(map[containerKey]*containerAgg)
	var order []containerKey
	var standaloneTotal, standaloneUsed uint64

	for _, d := range disks {
		if strings.EqualFold(d.FSType, "apfs") {
			if base, ok := darwinAPFSContainer(d.Device); ok && d.TotalBytes > 0 {
				key := containerKey{base: base, total: d.TotalBytes}
				agg, exists := containers[key]
				if !exists {
					agg = &containerAgg{total: d.TotalBytes}
					containers[key] = agg
					order = append(order, key)
				}
				if d.UsedBytes > agg.total-agg.used {
					agg.used = agg.total
				} else {
					agg.used += d.UsedBytes
				}
				continue
			}
		}
		standaloneTotal += d.TotalBytes
		standaloneUsed += d.UsedBytes
	}

	totalBytes = standaloneTotal
	usedBytes = standaloneUsed
	for _, key := range order {
		agg := containers[key]
		totalBytes += agg.total
		usedBytes += agg.used
	}
	path = disks[0].MountPoint
	if totalBytes > 0 {
		percent = clampPct(float64(usedBytes) / float64(totalBytes) * 100.0)
	}
	return path, totalBytes, usedBytes, percent
}
