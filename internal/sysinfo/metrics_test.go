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

func TestDarwinMetricParsers(t *testing.T) {
	if load1, ok := parseDarwinLoadAvg("{ 2.34 1.98 1.55 }\n"); !ok || load1 != 2.3 {
		t.Fatalf("parseDarwinLoadAvg = (%v, %v), want (2.3, true)", load1, ok)
	}

	topOut := "Processes: 412 total, 2 running, 410 sleeping\nCPU usage: 18.25% user, 6.75% sys, 75.00% idle \n"
	if cpu, ok := parseDarwinTopCPU(topOut); !ok || cpu != 25.0 {
		t.Fatalf("parseDarwinTopCPU = (%v, %v), want (25.0, true)", cpu, ok)
	}

	vmOut := `Mach Virtual Memory Statistics: (page size of 16384 bytes)
Pages free:                               10000.
Pages active:                             100000.
Pages inactive:                           50000.
Pages wired down:                         50000.
Pages occupied by compressor:             25000.
`
	wantUsed := uint64(100000+50000+25000) * 16384
	if used, ok := parseDarwinVMStat(vmOut); !ok || used != wantUsed {
		t.Fatalf("parseDarwinVMStat = (%d, %v), want (%d, true)", used, ok, wantUsed)
	}

	netOut := `Name       Mtu   Network       Address            Ipkts Ierrs     Ibytes    Opkts Oerrs     Obytes  Coll
lo0        16384 <Link#1>                        100000     0   99999999   100000     0   99999999     0
en0        1500  <Link#6>      aa:bb:cc:dd:ee:ff  50000     0   12345678    40000     0    8765432     0
en0        1500  192.168.1/24  192.168.1.10       50000     -   12345678    40000     -    8765432     -
utun3      1280  <Link#18>                         2000     0    1000000     1500     0     500000     0
`
	rx, tx, ok := parseDarwinNetstat(netOut)
	if !ok || rx != 13345678 || tx != 9265432 {
		t.Fatalf("parseDarwinNetstat = (%d, %d, %v), want (13345678, 9265432, true)", rx, tx, ok)
	}

	dfOut := `Filesystem   1024-blocks      Used Available Capacity  Mounted on
/dev/disk3s1s1 971350180  15000000 400000000     4%    /
devfs                200       200         0   100%    /dev
/dev/disk4s1  3900000000 100000000 3800000000    3%    /Volumes/External SSD
`
	disks := parseDarwinDF(dfOut)
	if len(disks) != 2 || disks[0].MountPoint != "/" || disks[1].MountPoint != "/Volumes/External SSD" {
		t.Fatalf("parseDarwinDF = %+v, want 2 volumes (/ and /Volumes/External SSD)", disks)
	}
}
