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
/dev/disk3s1s1 971350180  15000000 350000000     5%    /
devfs                200       200         0   100%    /dev
/dev/disk3s6   971350180   2097152 350000000     1%    /System/Volumes/VM
/dev/disk3s5   971350180 600000000 350000000    64%    /System/Volumes/Data
map auto_home          0         0         0   100%    /System/Volumes/Data/home
/dev/disk4s1  3900000000 100000000 3800000000    3%    /Volumes/External SSD
`
	disks := parseDarwinDF(dfOut)
	if len(disks) != 3 ||
		disks[0].MountPoint != "/" ||
		disks[1].MountPoint != "/System/Volumes/Data" ||
		disks[2].MountPoint != "/Volumes/External SSD" {
		t.Fatalf("parseDarwinDF = %+v, want 3 volumes (/, /System/Volumes/Data, /Volumes/External SSD)", disks)
	}
	if disks[1].Percent != 63.2 {
		t.Fatalf("data volume percent = %v, want 63.2", disks[1].Percent)
	}

	// Shared APFS container capacity (disk3s1s1 + disk3s5) must be counted once in aggregate totals.
	disks[0].FSType = "apfs"
	disks[1].FSType = "apfs"
	disks[2].FSType = "exfat"
	aggPath, aggTotal, aggUsed, aggPct := aggregateDarwinDisks(disks)
	wantAggTotal := uint64(971350180+3900000000) * 1024
	wantAggUsed := uint64(15000000+600000000+100000000) * 1024
	if aggPath != "/" || aggTotal != wantAggTotal || aggUsed != wantAggUsed || aggPct != 14.7 {
		t.Fatalf("aggregateDarwinDisks = (%q, %d, %d, %v), want (\"/\", %d, %d, 14.7)",
			aggPath, aggTotal, aggUsed, aggPct, wantAggTotal, wantAggUsed)
	}

	// Only System + Data volumes on same APFS container: aggregate should not halve usage.
	_, apfsTotal, apfsUsed, apfsPct := aggregateDarwinDisks(disks[:2])
	wantAPFSTotal := uint64(971350180) * 1024
	wantAPFSUsed := uint64(15000000+600000000) * 1024
	if apfsTotal != wantAPFSTotal || apfsUsed != wantAPFSUsed || apfsPct != 63.3 {
		t.Fatalf("aggregateDarwinDisks(System+Data) = (%d, %d, %v), want (%d, %d, 63.3)",
			apfsTotal, apfsUsed, apfsPct, wantAPFSTotal, wantAPFSUsed)
	}

	// Equal-sized independent HFS+/exFAT (or unknown FSType) partitions on the same disk
	// must NOT be deduplicated as an APFS container.
	for _, fsPair := range [][2]string{{"hfs", "hfs"}, {"exfat", "exfat"}, {"", ""}} {
		_, partTotal, partUsed, partPct := aggregateDarwinDisks([]DiskMetric{
			{Device: "/dev/disk4s1", MountPoint: "/Volumes/VolA", FSType: fsPair[0], TotalBytes: 1000, UsedBytes: 400},
			{Device: "/dev/disk4s2", MountPoint: "/Volumes/VolB", FSType: fsPair[1], TotalBytes: 1000, UsedBytes: 300},
		})
		if partTotal != 2000 || partUsed != 700 || partPct != 35.0 {
			t.Fatalf("aggregateDarwinDisks(%v) = (%d, %d, %v), want (2000, 700, 35.0)",
				fsPair, partTotal, partUsed, partPct)
		}
	}

	// APFS used sum is capped at the container total while sibling non-APFS partitions stay additive.
	_, mixedTotal, mixedUsed, mixedPct := aggregateDarwinDisks([]DiskMetric{
		{Device: "/dev/disk3s1s1", MountPoint: "/", FSType: "apfs", TotalBytes: 1000, UsedBytes: 400},
		{Device: "/dev/disk3s5", MountPoint: "/System/Volumes/Data", FSType: "apfs", TotalBytes: 1000, UsedBytes: 800},
		{Device: "/dev/disk4s1", MountPoint: "/Volumes/Part1", FSType: "hfs", TotalBytes: 500, UsedBytes: 100},
		{Device: "/dev/disk4s2", MountPoint: "/Volumes/Part2", FSType: "exfat", TotalBytes: 700, UsedBytes: 200},
	})
	if mixedTotal != 2200 || mixedUsed != 1300 || mixedPct != 59.1 {
		t.Fatalf("aggregateDarwinDisks(mixed) = (%d, %d, %v), want (2200, 1300, 59.1)",
			mixedTotal, mixedUsed, mixedPct)
	}
}

func TestParseDarwinBootTime(t *testing.T) {
	sec, ok := parseDarwinBootTime("{ sec = 1735000123, usec = 456789 } Tue Dec 24 00:02:03 2024\n")
	if !ok || sec != 1735000123 {
		t.Fatalf("parseDarwinBootTime = (%d, %v), want (1735000123, true)", sec, ok)
	}
	if _, ok := parseDarwinBootTime("invalid"); ok {
		t.Fatalf("expected invalid boottime to return ok=false")
	}
}

func TestCollectorVersionAndUptime(t *testing.T) {
	c := NewCollector()
	c.SetVersion("v0.1.4")
	m := c.Sample()
	if m.Version != "v0.1.4" {
		t.Fatalf("Version = %q, want v0.1.4", m.Version)
	}
	if m.DaemonUptimeSec < 0 {
		t.Fatalf("DaemonUptimeSec = %d, want >= 0", m.DaemonUptimeSec)
	}
}
