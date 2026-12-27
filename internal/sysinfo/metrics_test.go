package sysinfo

import (
	"runtime"
	"testing"
)

func TestCollectorSample(t *testing.T) {
	c := NewCollector()
	m := c.Sample()
	if m.CPUCores <= 0 {
		t.Fatalf("expected positive CPUCores, got %d", m.CPUCores)
	}
	if m.OS != runtime.GOOS || m.Arch != runtime.GOARCH {
		t.Fatalf("OS/Arch = %s/%s, want %s/%s", m.OS, m.Arch, runtime.GOOS, runtime.GOARCH)
	}
	if m.CollectedAt.IsZero() {
		t.Fatalf("expected non-zero CollectedAt")
	}
	if runtime.GOOS == "linux" {
		if m.MemTotalBytes == 0 {
			t.Fatalf("expected non-zero MemTotalBytes on linux")
		}
		if m.DiskTotalBytes == 0 {
			t.Fatalf("expected non-zero DiskTotalBytes on linux")
		}
		if m.MemPercent < 0 || m.MemPercent > 100 {
			t.Fatalf("invalid MemPercent: %v", m.MemPercent)
		}
		if m.DiskPercent < 0 || m.DiskPercent > 100 {
			t.Fatalf("invalid DiskPercent: %v", m.DiskPercent)
		}
	}
}
