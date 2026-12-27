//go:build linux

package sysinfo

import (
	"strings"
	"testing"
)

func TestParseProcStatCPULineExcludesGuestCounters(t *testing.T) {
	// Baseline: user=100, nice=10, system=0, idle=100, iowait=0, irq=0, softirq=0, steal=0, guest=0, guest_nice=0
	t1, i1, ok := parseProcStatCPULine("cpu  100 10 0 100 0 0 0 0 0 0")
	if !ok || t1 != 210 || i1 != 100 {
		t.Fatalf("t1 = (%d, %d, %v), want (210, 100, true)", t1, i1, ok)
	}

	// Interval: +50 guest (already counted inside user=150) and +50 idle (idle=150).
	t2, i2, ok := parseProcStatCPULine("cpu  150 10 0 150 0 0 0 0 50 0")
	if !ok || t2 != 310 || i2 != 150 {
		t.Fatalf("t2 = (%d, %d, %v), want (310, 150, true)", t2, i2, ok)
	}
	dTotal := float64(t2 - t1)
	dIdle := float64(i2 - i1)
	if got := clampPercent((1.0 - dIdle/dTotal) * 100.0); got != 50.0 {
		t.Fatalf("guest delta CPU = %v%%, want 50.0%%", got)
	}

	// Also confirm guest_nice (field 10) is excluded while steal (field 8) is included.
	t3, i3, ok := parseProcStatCPULine("cpu  150 30 0 150 0 0 0 20 50 20")
	if !ok || t3 != 350 || i3 != 150 {
		t.Fatalf("t3 = (%d, %d, %v), want (350, 150, true)", t3, i3, ok)
	}
}

func TestParseLinuxMountCandidatesIncludesZFS(t *testing.T) {
	mounts := strings.Join([]string{
		"/dev/sda1 / ext4 rw,relatime 0 0",
		"tank/data /data zfs rw,xattr,noacl 0 0",
		"tank/data /data-bind zfs rw 0 0",
		"none /zfs-none zfs rw 0 0",
		"tank/boot /boot/efi zfs rw 0 0",
		"nfs-server:/export /mnt/nfs nfs4 rw 0 0",
		"tmpfs /tmp tmpfs rw 0 0",
		"somepool /mnt/other ext4 rw 0 0",
	}, "\n")

	got := parseLinuxMountCandidates(strings.NewReader(mounts))
	want := []linuxMountCandidate{
		{device: "/dev/sda1", mountPoint: "/", fsType: "ext4"},
		{device: "tank/data", mountPoint: "/data", fsType: "zfs"},
		{device: "nfs-server:/export", mountPoint: "/mnt/nfs", fsType: "nfs4"},
	}
	if len(got) != len(want) {
		t.Fatalf("parseLinuxMountCandidates = %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("candidate[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}
	if isLinuxDataMountSource("", "zfs") {
		t.Fatalf("expected empty zfs source to be rejected")
	}
	if isLinuxDataMountSource("none", "zfs") {
		t.Fatalf("expected none zfs source to be rejected")
	}
}

func TestAggregateLinuxDisksSharedZFSPool(t *testing.T) {
	// Single ZFS dataset + ext4 root
	total, used, pct := aggregateLinuxDisks([]DiskMetric{
		{Device: "/dev/sda1", MountPoint: "/", FSType: "ext4", TotalBytes: 200, UsedBytes: 50},
		{Device: "tank/data", MountPoint: "/data", FSType: "zfs", TotalBytes: 700, UsedBytes: 400},
	})
	if total != 900 || used != 450 || pct != 50.0 {
		t.Fatalf("single ZFS + ext4 = (%d, %d, %v), want (900, 450, 50.0)", total, used, pct)
	}

	// Two quota-free datasets sharing 300 GB free space in pool "tank":
	// total must be 400 + 300 + 300 = 1000 (not 700 + 600 = 1300).
	total, used, pct = aggregateLinuxDisks([]DiskMetric{
		{Device: "tank/a", MountPoint: "/a", FSType: "zfs", TotalBytes: 700, UsedBytes: 400},
		{Device: "tank/b", MountPoint: "/b", FSType: "zfs", TotalBytes: 600, UsedBytes: 300},
	})
	if total != 1000 || used != 700 || pct != 70.0 {
		t.Fatalf("shared ZFS pool = (%d, %d, %v), want (1000, 700, 70.0)", total, used, pct)
	}

	// Two distinct ZFS pools remain additive.
	total, used, pct = aggregateLinuxDisks([]DiskMetric{
		{Device: "tank/a", MountPoint: "/a", FSType: "zfs", TotalBytes: 700, UsedBytes: 400},
		{Device: "backup/b", MountPoint: "/backup", FSType: "zfs", TotalBytes: 500, UsedBytes: 100},
	})
	if total != 1200 || used != 500 || pct != 41.7 {
		t.Fatalf("distinct ZFS pools = (%d, %d, %v), want (1200, 500, 41.7)", total, used, pct)
	}

	// Mixed ext4 root + shared ZFS pool (including root dataset + quota-constrained sibling).
	total, used, pct = aggregateLinuxDisks([]DiskMetric{
		{Device: "/dev/sda1", MountPoint: "/", FSType: "ext4", TotalBytes: 500, UsedBytes: 100},
		{Device: "tank", MountPoint: "/tank", FSType: "zfs", TotalBytes: 600, UsedBytes: 300},
		{Device: "tank/data", MountPoint: "/data", FSType: "zfs", TotalBytes: 500, UsedBytes: 200},
		{Device: "tank/quota", MountPoint: "/quota", FSType: "zfs", TotalBytes: 150, UsedBytes: 100},
	})
	// ext4: 100/500; tank pool: used=600, maxAvail=max(300,300,50)=300, total=900 -> agg: 700/1400 = 50.0%
	if total != 1400 || used != 700 || pct != 50.0 {
		t.Fatalf("mixed ext4 + shared ZFS pool = (%d, %d, %v), want (1400, 700, 50.0)", total, used, pct)
	}
}
