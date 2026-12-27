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
