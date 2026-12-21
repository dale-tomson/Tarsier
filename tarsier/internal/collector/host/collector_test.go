package host

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dale-tomson/Tarsier/internal/config"
	"github.com/dale-tomson/Tarsier/internal/model"
)

func TestComputeCPUPercentage_Table(t *testing.T) {
	tests := []struct {
		name string
		prev cpuTicks
		curr cpuTicks
		want float64
	}{
		{
			name: "normal tick delta 30 percent",
			prev: cpuTicks{total: 5000, idleAll: 3500},
			curr: cpuTicks{total: 6000, idleAll: 4200},
			want: 30.0,
		},
		{
			name: "zero tick delta returns zero without NaN",
			prev: cpuTicks{total: 6000, idleAll: 4200},
			curr: cpuTicks{total: 6000, idleAll: 4200},
			want: 0.0,
		},
		{
			name: "100 percent utilization",
			prev: cpuTicks{total: 5000, idleAll: 3500},
			curr: cpuTicks{total: 6000, idleAll: 3500},
			want: 100.0,
		},
		{
			name: "idle equals total delta",
			prev: cpuTicks{total: 5000, idleAll: 3500},
			curr: cpuTicks{total: 6000, idleAll: 4500},
			want: 0.0,
		},
		{
			name: "negative or zero total ticks delta",
			prev: cpuTicks{total: 6000, idleAll: 4200},
			curr: cpuTicks{total: 5000, idleAll: 4000},
			want: 0.0,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pct := computeCPUPercentage(tc.prev, tc.curr)
			if math.IsNaN(pct) {
				t.Fatalf("computeCPUPercentage returned NaN")
			}
			if math.Abs(pct-tc.want) > 0.01 {
				t.Fatalf("expected %.2f%% CPU, got %f", tc.want, pct)
			}
		})
	}
}

func TestParseMemory(t *testing.T) {
	tmpDir := t.TempDir()
	meminfoContent := `MemTotal:       16384000 kB
MemFree:         4096000 kB
MemAvailable:    8192000 kB
Buffers:          512000 kB
Cached:          2048000 kB
SwapCached:            0 kB
Active:          3000000 kB
Inactive:        1500000 kB
SReclaimable:     400000 kB
SwapTotal:       2097152 kB
SwapFree:        1048576 kB
`
	if err := os.WriteFile(filepath.Join(tmpDir, "meminfo"), []byte(meminfoContent), 0644); err != nil {
		t.Fatalf("write meminfo: %v", err)
	}

	now := int64(1731650000)
	samples, err := readMemoryMetrics(tmpDir, now)
	if err != nil {
		t.Fatalf("readMemoryMetrics failed: %v", err)
	}

	m := make(map[string]float64)
	for _, s := range samples {
		m[s.Metric] = s.Value
	}

	// Expected values:
	// MemTotal = 16384000 * 1024 = 16777216000
	// MemAvailable = 8192000 * 1024 = 8388608000
	// MemUsed = 16777216000 - 8388608000 = 8388608000
	// MemUsedPct = 50.0%
	// MemCached = (2048000 + 512000 + 400000) * 1024 = 3031040000
	// SwapTotal = 2097152 * 1024 = 2147483648
	// SwapUsed = (2097152 - 1048576) * 1024 = 1073741824

	if m["mem_total"] != 16777216000 {
		t.Errorf("mem_total: expected 16777216000, got %f", m["mem_total"])
	}
	if m["mem_available"] != 8388608000 {
		t.Errorf("mem_available: expected 8388608000, got %f", m["mem_available"])
	}
	if m["mem_used"] != 8388608000 {
		t.Errorf("mem_used: expected 8388608000, got %f", m["mem_used"])
	}
	if math.Abs(m["mem_used_pct"]-50.0) > 0.01 {
		t.Errorf("mem_used_pct: expected 50.0, got %f", m["mem_used_pct"])
	}
	if m["mem_cached"] != 3031040000 {
		t.Errorf("mem_cached: expected 3031040000, got %f", m["mem_cached"])
	}
	if m["swap_total"] != 2147483648 {
		t.Errorf("swap_total: expected 2147483648, got %f", m["swap_total"])
	}
	if m["swap_used"] != 1073741824 {
		t.Errorf("swap_used: expected 1073741824, got %f", m["swap_used"])
	}
}

func TestDiscoverMounts_FilteringAndDeduplication(t *testing.T) {
	tests := []struct {
		name            string
		mountinfo       string
		configuredDisks []string
		excludeFS       []string
		wantPresent     []string
		wantAbsent      []string
	}{
		{
			name: "standard host with pseudo-fs and bind mount deduplication",
			mountinfo: `36 35 98:0 / / rw,noatime master:1 - ext4 /dev/root rw,errors=remount-ro
37 36 98:0 / /var/lib/docker/bind rw master:1 - ext4 /dev/root rw
38 36 0:25 / /sys rw,nosuid,nodev,noexec,relatime - sysfs sysfs rw
39 36 0:26 / /proc rw,nosuid,nodev,noexec,relatime - proc proc rw
40 36 0:27 / /dev rw,nosuid - devtmpfs udev rw
41 36 0:28 / /dev/shm rw,nosuid,nodev - tmpfs tmpfs rw
42 36 259:1 / /mnt/data rw,relatime - xfs /dev/nvme0n1p1 rw
43 36 0:50 / /var/lib/docker/overlay2/abc/merged rw - overlay overlay rw
`,
			wantPresent: []string{"/", "/mnt/data"},
			wantAbsent:  []string{"/proc", "/sys", "/dev", "/dev/shm", "/var/lib/docker/overlay2/abc/merged", "/var/lib/docker/bind"},
		},
		{
			name: "container overlay root preservation",
			mountinfo: `50 49 0:60 / / rw,relatime - overlay overlay rw,lowerdir=/var/lib/docker
51 50 98:0 / /data rw - ext4 /dev/sda1 rw
`,
			wantPresent: []string{"/", "/data"},
		},
		{
			name: "include and exclude glob filtering",
			mountinfo: `36 35 98:0 / / rw,noatime master:1 - ext4 /dev/root rw
42 36 259:1 / /mnt/data rw,relatime - xfs /dev/nvme0n1p1 rw
44 36 0:61 / /mnt/nfs rw,relatime - nfs4 10.0.0.1:/share rw
45 36 8:16 / /data rw,relatime - ext4 /dev/sdb1 rw
`,
			configuredDisks: []string{"/", "/data"},
			excludeFS:       []string{"xfs", " nfs4 "},
			wantPresent:     []string{"/", "/data"},
			wantAbsent:      []string{"/mnt/data", "/mnt/nfs"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tmpDir := t.TempDir()
			proc1Dir := filepath.Join(tmpDir, "1")
			if err := os.MkdirAll(proc1Dir, 0755); err != nil {
				t.Fatalf("mkdir proc/1: %v", err)
			}
			if err := os.WriteFile(filepath.Join(proc1Dir, "mountinfo"), []byte(tc.mountinfo), 0644); err != nil {
				t.Fatalf("write mountinfo: %v", err)
			}

			mounts, err := discoverMounts(tmpDir, nil, tc.excludeFS)
			if err != nil {
				t.Fatalf("discoverMounts failed: %v", err)
			}

			mountMap := make(map[string]bool, len(mounts))
			for _, m := range mounts {
				mountMap[m] = true
			}

			for _, want := range tc.wantPresent {
				if !mountMap[want] {
					t.Errorf("expected mount point %q in %v", want, mounts)
				}
			}
			for _, absent := range tc.wantAbsent {
				if mountMap[absent] {
					t.Errorf("unexpected mount point %q in %v", absent, mounts)
				}
			}

			if len(tc.configuredDisks) > 0 {
				included, err := discoverMounts(tmpDir, tc.configuredDisks, tc.excludeFS)
				if err != nil {
					t.Fatalf("discoverMounts with configuredDisks failed: %v", err)
				}
				if len(included) != len(tc.configuredDisks) {
					t.Fatalf("expected %d configured mounts, got %v", len(tc.configuredDisks), included)
				}
				for i, want := range tc.configuredDisks {
					if included[i] != want {
						t.Errorf("configured mount[%d]: expected %q, got %q", i, want, included[i])
					}
				}
			}
		})
	}
}

func TestParseNetwork_ExcludesVirtualInterfaces(t *testing.T) {
	tests := []struct {
		name        string
		netdev1     string
		netdev2     string
		hasSecond   bool
		wantRx1     uint64
		wantTx1     uint64
		wantDeltaRx uint64
		wantDeltaTx uint64
	}{
		{
			name: "excludes lo, veth, and bridge interfaces",
			netdev1: `Inter-|   Receive                                                |  Transmit
 face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets errs drop fifo colls carrier compressed
    lo: 1000000    1000    0    0    0     0          0         0  1000000    1000    0    0    0     0       0          0
  eth0: 5000000    5000    0    0    0     0          0         0  2000000    2000    0    0    0     0       0          0
veth12:  500000     500    0    0    0     0          0         0   500000     500    0    0    0     0       0          0
docker0: 800000     800    0    0    0     0          0         0   800000     800    0    0    0     0       0          0
br-123:  400000     400    0    0    0     0          0         0   400000     400    0    0    0     0       0          0
`,
			netdev2: `Inter-|   Receive                                                |  Transmit
 face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets errs drop fifo colls carrier compressed
    lo: 2000000    2000    0    0    0     0          0         0  2000000    2000    0    0    0     0       0          0
  eth0: 8000000    8000    0    0    0     0          0         0  4000000    4000    0    0    0     0       0          0
veth12: 1500000    1500    0    0    0     0          0         0  1500000    1500    0    0    0     0       0          0
docker0:1800000    1800    0    0    0     0          0         0  1800000    1800    0    0    0     0       0          0
br-123: 1400000    1400    0    0    0     0          0         0  1400000    1400    0    0    0     0       0          0
`,
			hasSecond:   true,
			wantRx1:     5000000,
			wantTx1:     2000000,
			wantDeltaRx: 3000000,
			wantDeltaTx: 2000000,
		},
		{
			name: "handles empty or malformed net dev file",
			netdev1: `Inter-|   Receive                                                |  Transmit
 face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets errs drop fifo colls carrier compressed
malformed_no_colon
short: 100 1 0
badnum: notanumber 0 0 0 0 0 0 0 badtx 0 0 0 0 0 0 0
`,
			netdev2:     "",
			hasSecond:   true,
			wantRx1:     0,
			wantTx1:     0,
			wantDeltaRx: 0,
			wantDeltaTx: 0,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tmpDir := t.TempDir()
			netDir := filepath.Join(tmpDir, "net")
			if err := os.MkdirAll(netDir, 0755); err != nil {
				t.Fatalf("mkdir net: %v", err)
			}

			if err := os.WriteFile(filepath.Join(netDir, "dev"), []byte(tc.netdev1), 0644); err != nil {
				t.Fatalf("write net/dev: %v", err)
			}

			snap1, err := readNetIO(tmpDir)
			if err != nil {
				t.Fatalf("readNetIO failed: %v", err)
			}
			if snap1.rxBytes != tc.wantRx1 || snap1.txBytes != tc.wantTx1 {
				t.Fatalf("expected counters (rx: %d, tx: %d), got rx: %d, tx: %d", tc.wantRx1, tc.wantTx1, snap1.rxBytes, snap1.txBytes)
			}

			if tc.hasSecond {
				if err := os.WriteFile(filepath.Join(netDir, "dev"), []byte(tc.netdev2), 0644); err != nil {
					t.Fatalf("write net/dev 2: %v", err)
				}

				snap2, err := readNetIO(tmpDir)
				if err != nil {
					t.Fatalf("readNetIO 2 failed: %v", err)
				}

				deltaRx := snap2.rxBytes - snap1.rxBytes
				deltaTx := snap2.txBytes - snap1.txBytes
				if deltaRx != tc.wantDeltaRx || deltaTx != tc.wantDeltaTx {
					t.Fatalf("expected deltaRx=%d, deltaTx=%d, got %d, %d", tc.wantDeltaRx, tc.wantDeltaTx, deltaRx, deltaTx)
				}
			}
		})
	}
}

func TestCollector_LifecycleAndNonBlocking(t *testing.T) {
	tmpDir := t.TempDir()

	// Write initial mock proc fixtures
	stat1 := "cpu  1000 200 300 3500 100 0 0 0 0 0\n"
	_ = os.WriteFile(filepath.Join(tmpDir, "stat"), []byte(stat1), 0644)
	_ = os.WriteFile(filepath.Join(tmpDir, "loadavg"), []byte("0.50 0.30 0.20 1/100 1234\n"), 0644)
	meminfo := "MemTotal: 1000000 kB\nMemFree: 500000 kB\nMemAvailable: 500000 kB\nBuffers: 0 kB\nCached: 0 kB\nSReclaimable: 0 kB\nSwapTotal: 0 kB\nSwapFree: 0 kB\n"
	_ = os.WriteFile(filepath.Join(tmpDir, "meminfo"), []byte(meminfo), 0644)
	diskstats1 := "   8       0 sda 10 0 100 50 20 0 200 60 0 110 110\n"
	_ = os.WriteFile(filepath.Join(tmpDir, "diskstats"), []byte(diskstats1), 0644)
	netDir := filepath.Join(tmpDir, "net")
	_ = os.MkdirAll(netDir, 0755)
	netdev1 := "Inter-|   Receive\n face |bytes\n  eth0: 1000 0 0 0 0 0 0 0 2000 0 0 0 0 0 0 0\n"
	_ = os.WriteFile(filepath.Join(netDir, "dev"), []byte(netdev1), 0644)

	// Mock statfsFunc
	origStatfs := statfsFunc
	defer func() { statfsFunc = origStatfs }()
	statfsFunc = func(path string) (StatfsData, error) {
		return StatfsData{
			Blocks: 1000000,
			Bfree:  400000,
			Bavail: 400000,
			Bsize:  4096,
		}, nil
	}

	out := make(chan model.MetricSample, 100)
	c, err := NewCollector(
		config.HostConfig{Disks: []string{"/"}},
		out,
		WithProcDir(tmpDir),
		WithInterval(50*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewCollector failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Tick 1: Baseline suppression test
	if err := c.Collect(ctx); err != nil {
		t.Fatalf("Collect tick 1 failed: %v", err)
	}

	// Drain tick 1 samples: only gauge metrics should exist, NO delta metrics
	var tick1Samples []model.MetricSample
drain1:
	for {
		select {
		case s := <-out:
			tick1Samples = append(tick1Samples, s)
		default:
			break drain1
		}
	}

	for _, s := range tick1Samples {
		if s.Metric == "cpu_pct" || s.Metric == "disk_read_bps" || s.Metric == "disk_write_bps" || s.Metric == "net_rx_bps" || s.Metric == "net_tx_bps" {
			t.Fatalf("delta metric %q was emitted on tick 1 baseline", s.Metric)
		}
	}
	if len(tick1Samples) == 0 {
		t.Fatalf("expected gauge metrics on tick 1, got 0 samples")
	}

	// Update proc files for tick 2
	time.Sleep(20 * time.Millisecond)
	stat2 := "cpu  1250 200 350 4200 100 0 0 0 0 0\n"
	_ = os.WriteFile(filepath.Join(tmpDir, "stat"), []byte(stat2), 0644)
	diskstats2 := "   8       0 sda 20 0 200 50 30 0 300 60 0 110 110\n"
	_ = os.WriteFile(filepath.Join(tmpDir, "diskstats"), []byte(diskstats2), 0644)
	netdev2 := "Inter-|   Receive\n face |bytes\n  eth0: 3000 0 0 0 0 0 0 0 4000 0 0 0 0 0 0 0\n"
	_ = os.WriteFile(filepath.Join(netDir, "dev"), []byte(netdev2), 0644)

	// Tick 2: Deltas should now be emitted
	if err := c.Collect(ctx); err != nil {
		t.Fatalf("Collect tick 2 failed: %v", err)
	}

	var tick2Samples []model.MetricSample
drain2:
	for {
		select {
		case s := <-out:
			tick2Samples = append(tick2Samples, s)
		default:
			break drain2
		}
	}

	metricsFound := make(map[string]bool)
	for _, s := range tick2Samples {
		metricsFound[s.Metric] = true
	}

	expectedDeltas := []string{"cpu_pct", "disk_read_bps", "disk_write_bps", "net_rx_bps", "net_tx_bps"}
	for _, m := range expectedDeltas {
		if !metricsFound[m] {
			t.Errorf("expected delta metric %q was not emitted on tick 2", m)
		}
	}

	// Run background collector and test clean cancellation
	done := make(chan struct{})
	go func() {
		c.Run(ctx)
		close(done)
	}()

	time.Sleep(70 * time.Millisecond)
	cancel()

	select {
	case <-done:
		// Clean exit
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("Run did not exit cleanly on context cancellation")
	}
}

func TestNewHostCollector_DayDurationInterval(t *testing.T) {
	c, err := NewCollector(config.HostConfig{Interval: "1d"}, make(chan model.MetricSample, 1))
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	if c.interval != 24*time.Hour {
		t.Errorf("interval = %v, want %v", c.interval, 24*time.Hour)
	}
}

func drainSamples(ch chan model.MetricSample) []model.MetricSample {
	var out []model.MetricSample
	for {
		select {
		case s := <-ch:
			out = append(out, s)
		default:
			return out
		}
	}
}

func hasMetric(samples []model.MetricSample, metric string) (model.MetricSample, bool) {
	for _, s := range samples {
		if s.Metric == metric {
			return s, true
		}
	}
	return model.MetricSample{}, false
}

func TestHostCollector_FailedReadDoesNotSpike(t *testing.T) {
	tmpDir := t.TempDir()
	_ = os.WriteFile(filepath.Join(tmpDir, "stat"), []byte("cpu  5000 0 0 3500 0 0 0 0 0 0\n"), 0644)
	_ = os.WriteFile(filepath.Join(tmpDir, "loadavg"), []byte("0.50 0.30 0.20 1/100 1234\n"), 0644)
	_ = os.WriteFile(filepath.Join(tmpDir, "meminfo"), []byte("MemTotal: 1000000 kB\nMemFree: 500000 kB\nMemAvailable: 500000 kB\nBuffers: 0 kB\nCached: 0 kB\nSReclaimable: 0 kB\nSwapTotal: 0 kB\nSwapFree: 0 kB\n"), 0644)
	// diskstats intentionally absent on tick 1

	origStatfs := statfsFunc
	defer func() { statfsFunc = origStatfs }()
	statfsFunc = func(path string) (StatfsData, error) {
		return StatfsData{Blocks: 1000, Bfree: 500, Bavail: 500, Bsize: 4096}, nil
	}

	out := make(chan model.MetricSample, 100)
	c, err := NewCollector(config.HostConfig{Disks: []string{"/"}}, out, WithProcDir(tmpDir))
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	ctx := context.Background()

	// Tick 1: diskstats missing
	if err := c.Collect(ctx); err != nil {
		t.Fatalf("tick 1: %v", err)
	}
	drainSamples(out)

	// Tick 2: diskstats appears; this must only capture the disk baseline
	_ = os.WriteFile(filepath.Join(tmpDir, "diskstats"), []byte("   8       0 sda 10 0 1000 50 20 0 2000 60 0 110 110\n"), 0644)
	if err := c.Collect(ctx); err != nil {
		t.Fatalf("tick 2: %v", err)
	}
	tick2 := drainSamples(out)
	if _, ok := hasMetric(tick2, "disk_read_bps"); ok {
		t.Fatalf("tick 2 after failed read emitted disk_read_bps spike")
	}
	if _, ok := hasMetric(tick2, "disk_write_bps"); ok {
		t.Fatalf("tick 2 after failed read emitted disk_write_bps spike")
	}

	// Anchor tick 2 timestamp one second in the past so the rate is predictable.
	c.mu.Lock()
	c.prevDiskTime = time.Now().Add(-time.Second)
	c.mu.Unlock()

	// Tick 3: +1000 sectors read, +2000 sectors written
	_ = os.WriteFile(filepath.Join(tmpDir, "diskstats"), []byte("   8       0 sda 10 0 2000 50 20 0 4000 60 0 110 110\n"), 0644)
	if err := c.Collect(ctx); err != nil {
		t.Fatalf("tick 3: %v", err)
	}
	tick3 := drainSamples(out)
	readSample, ok := hasMetric(tick3, "disk_read_bps")
	if !ok {
		t.Fatalf("tick 3 missing disk_read_bps")
	}
	writeSample, ok := hasMetric(tick3, "disk_write_bps")
	if !ok {
		t.Fatalf("tick 3 missing disk_write_bps")
	}
	// 1000 sectors * 512 bytes = 512000 bytes per ~1s; 2000 sectors = 1024000 bytes
	if readSample.Value < 400000 || readSample.Value > 520000 {
		t.Errorf("disk_read_bps = %f, want approx 512000", readSample.Value)
	}
	if writeSample.Value < 800000 || writeSample.Value > 1040000 {
		t.Errorf("disk_write_bps = %f, want approx 1024000", writeSample.Value)
	}
}

func TestHostCollector_CPUCounterResetSkipped(t *testing.T) {
	tmpDir := t.TempDir()
	_ = os.WriteFile(filepath.Join(tmpDir, "loadavg"), []byte("0.50 0.30 0.20 1/100 1234\n"), 0644)
	_ = os.WriteFile(filepath.Join(tmpDir, "meminfo"), []byte("MemTotal: 1000000 kB\nMemFree: 500000 kB\nMemAvailable: 500000 kB\nBuffers: 0 kB\nCached: 0 kB\nSReclaimable: 0 kB\nSwapTotal: 0 kB\nSwapFree: 0 kB\n"), 0644)

	origStatfs := statfsFunc
	defer func() { statfsFunc = origStatfs }()
	statfsFunc = func(path string) (StatfsData, error) {
		return StatfsData{Blocks: 1000, Bfree: 500, Bavail: 500, Bsize: 4096}, nil
	}

	out := make(chan model.MetricSample, 100)
	c, err := NewCollector(config.HostConfig{Disks: []string{"/"}}, out, WithProcDir(tmpDir))
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	ctx := context.Background()

	_ = os.WriteFile(filepath.Join(tmpDir, "stat"), []byte("cpu  5000 0 0 3500 0 0 0 0 0 0\n"), 0644)
	_ = c.Collect(ctx)
	drainSamples(out)

	// Counter reset: total drops below previous total
	_ = os.WriteFile(filepath.Join(tmpDir, "stat"), []byte("cpu  1000 0 0 500 0 0 0 0 0 0\n"), 0644)
	_ = c.Collect(ctx)
	resetTick := drainSamples(out)
	if _, ok := hasMetric(resetTick, "cpu_pct"); ok {
		t.Fatalf("cpu_pct emitted on counter reset tick")
	}

	// Next tick recovers from the new baseline
	_ = os.WriteFile(filepath.Join(tmpDir, "stat"), []byte("cpu  1100 0 0 600 0 0 0 0 0 0\n"), 0644)
	_ = c.Collect(ctx)
	recoverTick := drainSamples(out)
	if _, ok := hasMetric(recoverTick, "cpu_pct"); !ok {
		t.Fatalf("cpu_pct not emitted on tick after counter reset")
	}
}

func TestIsExcludedInterface(t *testing.T) {
	tests := []struct {
		name string
		want bool
	}{
		{"eth0", false},
		{"enp3s0", false},
		{"lo", true},
		{"veth123", true},
		{"docker0", true},
		{"br-abc", true},
		{"virbr0", true},
		{"lxc0", true},
		{"lxcbr0", true},
		{"vnet1", true},
		{"cilium_net", true},
		{"cilium_host", true},
	}
	for _, tc := range tests {
		if got := isExcludedInterface(tc.name); got != tc.want {
			t.Errorf("isExcludedInterface(%q) = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestReadNetIO_PrefersPID1(t *testing.T) {
	pid1 := "Inter-|   Receive\n face |bytes\n  eth0: 7000 0 0 0 0 0 0 0 9000 0 0 0 0 0 0 0\n"
	netdev := "Inter-|   Receive\n face |bytes\n  eth0: 111 0 0 0 0 0 0 0 222 0 0 0 0 0 0 0\n"

	t.Run("prefers 1/net/dev when present", func(t *testing.T) {
		tmpDir := t.TempDir()
		_ = os.MkdirAll(filepath.Join(tmpDir, "1", "net"), 0755)
		_ = os.MkdirAll(filepath.Join(tmpDir, "net"), 0755)
		_ = os.WriteFile(filepath.Join(tmpDir, "1", "net", "dev"), []byte(pid1), 0644)
		_ = os.WriteFile(filepath.Join(tmpDir, "net", "dev"), []byte(netdev), 0644)

		snap, err := readNetIO(tmpDir)
		if err != nil {
			t.Fatalf("readNetIO: %v", err)
		}
		if snap.rxBytes != 7000 || snap.txBytes != 9000 {
			t.Errorf("got rx=%d tx=%d, want rx=7000 tx=9000", snap.rxBytes, snap.txBytes)
		}
	})

	t.Run("falls back to net/dev", func(t *testing.T) {
		tmpDir := t.TempDir()
		_ = os.MkdirAll(filepath.Join(tmpDir, "net"), 0755)
		_ = os.WriteFile(filepath.Join(tmpDir, "net", "dev"), []byte(netdev), 0644)

		snap, err := readNetIO(tmpDir)
		if err != nil {
			t.Fatalf("readNetIO: %v", err)
		}
		if snap.rxBytes != 111 || snap.txBytes != 222 {
			t.Errorf("got rx=%d tx=%d, want rx=111 tx=222", snap.rxBytes, snap.txBytes)
		}
	})
}

func TestUnescapeMountPath(t *testing.T) {
	tests := []struct {
		in   string
		want string
	}{
		{`/mnt/my\040disk`, "/mnt/my disk"},
		{`/mnt/tab\011here`, "/mnt/tab\there"},
		{`/mnt/back\134slash`, `/mnt/back\slash`},
		{`/var/lib`, "/var/lib"},
		{`/mnt/bad\999`, `/mnt/bad\999`},
		{`/mnt/trail\04`, `/mnt/trail\04`},
	}
	for _, tc := range tests {
		if got := unescapeMountPath(tc.in); got != tc.want {
			t.Errorf("unescapeMountPath(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestParseMountinfoAndMounts_OctalEscapes(t *testing.T) {
	tmpDir := t.TempDir()
	mountinfo := "36 29 8:1 / /mnt/my\\040disk rw,relatime shared:1 - ext4 /dev/sda1 rw\n"
	mountinfoPath := filepath.Join(tmpDir, "mountinfo")
	if err := os.WriteFile(mountinfoPath, []byte(mountinfo), 0644); err != nil {
		t.Fatalf("write mountinfo: %v", err)
	}
	mounts, err := parseMountinfo(mountinfoPath, map[string]struct{}{})
	if err != nil {
		t.Fatalf("parseMountinfo: %v", err)
	}
	if len(mounts) != 1 || mounts[0] != "/mnt/my disk" {
		t.Fatalf("parseMountinfo = %q, want [/mnt/my disk]", mounts)
	}

	mountsContent := "/dev/sdb1 /mnt/data\\040set ext4 rw 0 0\n"
	mountsPath := filepath.Join(tmpDir, "mounts")
	if err := os.WriteFile(mountsPath, []byte(mountsContent), 0644); err != nil {
		t.Fatalf("write mounts: %v", err)
	}
	got, err := parseMounts(mountsPath, map[string]struct{}{})
	if err != nil {
		t.Fatalf("parseMounts: %v", err)
	}
	if len(got) != 1 || got[0] != "/mnt/data set" {
		t.Fatalf("parseMounts = %q, want [/mnt/data set]", got)
	}
}

func TestReadDiskIO_LVMAndRAIDFallback(t *testing.T) {
	tests := []struct {
		name      string
		diskstats string
		wantRead  uint64
		wantWrite uint64
	}{
		{
			name: "sda plus dm-0 counts only raw sda",
			diskstats: "   8       0 sda 10 0 100 50 20 0 200 60 0 110 110\n" +
				" 253       0 dm-0 10 0 9999 50 20 0 8888 60 0 110 110\n",
			wantRead:  100 * 512,
			wantWrite: 200 * 512,
		},
		{
			name:      "only md0 falls back to md",
			diskstats: "   9       0 md0 10 0 300 50 20 0 400 60 0 110 110\n",
			wantRead:  300 * 512,
			wantWrite: 400 * 512,
		},
		{
			name:      "only dm-0 falls back to dm",
			diskstats: " 253       0 dm-0 10 0 500 50 20 0 600 60 0 110 110\n",
			wantRead:  500 * 512,
			wantWrite: 600 * 512,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tmpDir := t.TempDir()
			if err := os.WriteFile(filepath.Join(tmpDir, "diskstats"), []byte(tc.diskstats), 0644); err != nil {
				t.Fatalf("write diskstats: %v", err)
			}
			snap, err := readDiskIO(tmpDir)
			if err != nil {
				t.Fatalf("readDiskIO: %v", err)
			}
			if snap.readBytes != tc.wantRead || snap.writeBytes != tc.wantWrite {
				t.Fatalf("got read=%d write=%d, want read=%d write=%d",
					snap.readBytes, snap.writeBytes, tc.wantRead, tc.wantWrite)
			}
		})
	}
}

func TestReadDiskSpace_TimeoutSkipsHungMount(t *testing.T) {
	origStatfs := statfsFunc
	origTimeout := statfsTimeout
	defer func() {
		statfsFunc = origStatfs
		statfsTimeout = origTimeout
	}()

	release := make(chan struct{})
	var hungCalls atomic.Int32
	statfsTimeout = 50 * time.Millisecond
	statfsFunc = func(path string) (StatfsData, error) {
		if path == "/mnt/hung" {
			hungCalls.Add(1)
			<-release
		}
		return StatfsData{Blocks: 1000, Bfree: 500, Bavail: 500, Bsize: 4096}, nil
	}

	ctx := context.Background()
	start := time.Now()
	samples := readDiskSpace(ctx, []string{"/", "/mnt/hung"}, "", 1000)
	elapsed := time.Since(start)
	if elapsed > time.Second {
		t.Fatalf("readDiskSpace took %v, expected timeout skip within ~50ms", elapsed)
	}

	countFor := func(mount string) int {
		entity := "disk:" + mount
		n := 0
		for _, s := range samples {
			if s.Entity == entity {
				n++
			}
		}
		return n
	}
	if countFor("/") != 4 {
		t.Errorf("healthy mount emitted %d samples, want 4", countFor("/"))
	}
	if countFor("/mnt/hung") != 0 {
		t.Errorf("hung mount emitted %d samples, want 0", countFor("/mnt/hung"))
	}

	// Second pass while the first statfs goroutine is still blocked: must skip
	// without spawning a second goroutine for the same mount.
	start2 := time.Now()
	samples2 := readDiskSpace(ctx, []string{"/mnt/hung"}, "", 1000)
	if time.Since(start2) > 25*time.Millisecond {
		t.Errorf("second pass on hung mount should skip immediately")
	}
	if len(samples2) != 0 {
		t.Errorf("second pass emitted %d samples for hung mount, want 0", len(samples2))
	}
	if got := hungCalls.Load(); got != 1 {
		t.Errorf("hung statfs calls = %d, want 1", got)
	}

	close(release)
	deadline := time.Now().Add(time.Second)
	for {
		statfsInFlightMu.Lock()
		n := len(statfsInFlight)
		statfsInFlightMu.Unlock()
		if n == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("in-flight statfs map did not clear")
		}
		time.Sleep(5 * time.Millisecond)
	}
}
