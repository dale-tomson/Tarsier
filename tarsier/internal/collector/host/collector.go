package host

import (
	"context"
	"log"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dale-tomson/Tarsier/internal/config"
	"github.com/dale-tomson/Tarsier/internal/model"
)

// CollectorOption defines functional configuration for HostCollector.
type CollectorOption func(*HostCollector)

// WithProcDir overrides the proc directory path.
func WithProcDir(dir string) CollectorOption {
	return func(c *HostCollector) {
		if dir != "" {
			c.hostProc = dir
		}
	}
}

// WithSysDir overrides the sys directory path.
func WithSysDir(dir string) CollectorOption {
	return func(c *HostCollector) {
		if dir != "" {
			c.hostSys = dir
		}
	}
}

// WithRootDir overrides the host root mount directory path.
func WithRootDir(dir string) CollectorOption {
	return func(c *HostCollector) {
		if dir != "" {
			c.hostRoot = dir
		}
	}
}

// WithInterval overrides the collection interval.
func WithInterval(d time.Duration) CollectorOption {
	return func(c *HostCollector) {
		if d > 0 {
			c.interval = d
		}
	}
}

// HostCollector periodically gathers host telemetry and emits samples onto an outbound channel.
type HostCollector struct {
	cfg      config.HostConfig
	out      chan<- model.MetricSample
	hostProc string
	hostSys  string
	hostRoot string
	interval time.Duration

	mu              sync.Mutex
	hasCPUBaseline  bool
	prevCPUs        map[string]cpuTicks
	hasDiskBaseline bool
	prevDiskIO      diskIOSnapshot
	prevDiskTime    time.Time
	hasNetBaseline  bool
	prevNetIO       netIOSnapshot
	prevNetTime     time.Time

	dropped atomic.Uint64
}

// NewCollector constructs a HostCollector using HostConfig and environment defaults.
func NewCollector(cfg config.HostConfig, out chan<- model.MetricSample, opts ...CollectorOption) (*HostCollector, error) {
	procDir := os.Getenv("HOST_PROC")
	if procDir == "" {
		procDir = "/proc"
	}

	sysDir := os.Getenv("HOST_SYS")
	if sysDir == "" {
		sysDir = "/sys"
	}

	rootDir := os.Getenv("HOST_ROOT")
	if rootDir == "" {
		rootDir = "/"
	}

	interval := 10 * time.Second
	if cfg.Interval != "" {
		if d, err := config.ParseDuration(cfg.Interval); err == nil && d > 0 {
			interval = d
		}
	}

	c := &HostCollector{
		cfg:      cfg,
		out:      out,
		hostProc: procDir,
		hostSys:  sysDir,
		hostRoot: rootDir,
		interval: interval,
		prevCPUs: make(map[string]cpuTicks),
	}

	for _, opt := range opts {
		opt(c)
	}

	return c, nil
}

// Dropped returns the total number of dropped samples due to saturated outbound channel.
func (c *HostCollector) Dropped() uint64 {
	return c.dropped.Load()
}

// emit sends a sample non-blockingly, incrementing dropped counter on saturation.
func (c *HostCollector) emit(ctx context.Context, s model.MetricSample) {
	select {
	case c.out <- s:
	case <-ctx.Done():
	default:
		c.dropped.Add(1)
	}
}

// Collect executes a single telemetry gathering pass across host subsystems.
// Reads (including statfs) happen outside c.mu; the mutex only serializes baseline state.
func (c *HostCollector) Collect(ctx context.Context) error {
	now := time.Now()
	nowUnix := now.Unix()

	// 1. CPU Ticks
	currCPUs, errCPU := readCPUTicks(c.hostProc)
	if errCPU != nil {
		log.Printf("host collector: warning reading cpu stat: %v", errCPU)
	}

	// 2. Load Average (Gauge)
	if loadSamples, err := readLoadAvg(c.hostProc, nowUnix); err == nil {
		for _, s := range loadSamples {
			c.emit(ctx, s)
		}
	} else {
		log.Printf("host collector: warning reading loadavg: %v", err)
	}

	// 3. Memory & Swap (Gauge)
	if memSamples, err := readMemoryMetrics(c.hostProc, nowUnix); err == nil {
		for _, s := range memSamples {
			c.emit(ctx, s)
		}
	} else {
		log.Printf("host collector: warning reading meminfo: %v", err)
	}

	// 4. Filesystem Discovery & Space (Gauge)
	mounts, errMounts := discoverMounts(c.hostProc, c.cfg.Disks, c.cfg.DiskExcludeFS)
	if errMounts == nil {
		spaceSamples := readDiskSpace(ctx, mounts, c.hostRoot, nowUnix)
		for _, s := range spaceSamples {
			c.emit(ctx, s)
		}
	} else {
		log.Printf("host collector: warning discovering mounts: %v", errMounts)
	}

	// 5. Disk I/O Counters
	currDiskIO, errDiskIO := readDiskIO(c.hostProc)
	if errDiskIO != nil {
		log.Printf("host collector: warning reading diskstats: %v", errDiskIO)
	}

	// 6. Network I/O Counters
	currNetIO, errNetIO := readNetIO(c.hostProc)
	if errNetIO != nil {
		log.Printf("host collector: warning reading net/dev: %v", errNetIO)
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	// 7. Emit CPU % deltas using an independent baseline
	if errCPU == nil {
		if !c.hasCPUBaseline {
			c.prevCPUs = currCPUs
			c.hasCPUBaseline = true
		} else {
			if prev, ok := c.prevCPUs["cpu"]; ok {
				if curr, ok := currCPUs["cpu"]; ok && curr.total > prev.total {
					c.emit(ctx, model.MetricSample{
						Entity: "host",
						Metric: "cpu_pct",
						TS:     nowUnix,
						Value:  computeCPUPercentage(prev, curr),
					})
				}
			}
			c.prevCPUs = currCPUs
		}
	}

	// 8. Emit Disk I/O bps deltas using an independent baseline
	if errDiskIO == nil {
		if !c.hasDiskBaseline {
			c.prevDiskIO = currDiskIO
			c.prevDiskTime = now
			c.hasDiskBaseline = true
		} else {
			deltaSec := now.Sub(c.prevDiskTime).Seconds()
			if deltaSec <= 0 {
				deltaSec = 1.0
			}
			if currDiskIO.readBytes >= c.prevDiskIO.readBytes {
				c.emit(ctx, model.MetricSample{
					Entity: "host",
					Metric: "disk_read_bps",
					TS:     nowUnix,
					Value:  float64(currDiskIO.readBytes-c.prevDiskIO.readBytes) / deltaSec,
				})
			}
			if currDiskIO.writeBytes >= c.prevDiskIO.writeBytes {
				c.emit(ctx, model.MetricSample{
					Entity: "host",
					Metric: "disk_write_bps",
					TS:     nowUnix,
					Value:  float64(currDiskIO.writeBytes-c.prevDiskIO.writeBytes) / deltaSec,
				})
			}
			c.prevDiskIO = currDiskIO
			c.prevDiskTime = now
		}
	}

	// 9. Emit Network I/O bps deltas using an independent baseline
	if errNetIO == nil {
		if !c.hasNetBaseline {
			c.prevNetIO = currNetIO
			c.prevNetTime = now
			c.hasNetBaseline = true
		} else {
			deltaSec := now.Sub(c.prevNetTime).Seconds()
			if deltaSec <= 0 {
				deltaSec = 1.0
			}
			if currNetIO.rxBytes >= c.prevNetIO.rxBytes {
				c.emit(ctx, model.MetricSample{
					Entity: "host",
					Metric: "net_rx_bps",
					TS:     nowUnix,
					Value:  float64(currNetIO.rxBytes-c.prevNetIO.rxBytes) / deltaSec,
				})
			}
			if currNetIO.txBytes >= c.prevNetIO.txBytes {
				c.emit(ctx, model.MetricSample{
					Entity: "host",
					Metric: "net_tx_bps",
					TS:     nowUnix,
					Value:  float64(currNetIO.txBytes-c.prevNetIO.txBytes) / deltaSec,
				})
			}
			c.prevNetIO = currNetIO
			c.prevNetTime = now
		}
	}

	return nil
}

// Run executes the periodic collection ticker loop until ctx cancels.
func (c *HostCollector) Run(ctx context.Context) {
	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()

	// Initial collection pass
	_ = c.Collect(ctx)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_ = c.Collect(ctx)
		}
	}
}
