package host

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/dale-tomson/Tarsier/internal/model"
)

var defaultExcludeFS = map[string]struct{}{
	"tmpfs":       {},
	"overlay":     {},
	"squashfs":    {},
	"devtmpfs":    {},
	"proc":        {},
	"sysfs":       {},
	"cgroup":      {},
	"cgroup2":     {},
	"devpts":      {},
	"mqueue":      {},
	"hugetlbfs":   {},
	"debugfs":     {},
	"tracefs":     {},
	"securityfs":  {},
	"fusectl":     {},
	"nsfs":        {},
	"autofs":      {},
	"binfmt_misc": {},
	"configfs":    {},
	"ramfs":       {},
	"pstore":      {},
	"bpf":         {},
}

// Regex for physical block devices in diskstats (whole disks, no partitions)
var physicalDiskRe = regexp.MustCompile(`^(sd[a-z]+|nvme[0-9]+n[0-9]+|vd[a-z]+|xvd[a-z]+|mmcblk[0-9]+)$`)

// Regex for logical volumes used only when no raw physical disk is present.
var logicalDiskRe = regexp.MustCompile(`^(md[0-9]+|dm-[0-9]+)$`)

// unescapeMountPath decodes 3-digit octal escapes (e.g. \040 for space) used by
// Linux /proc/mountinfo and /proc/mounts.
func unescapeMountPath(s string) string {
	if !strings.ContainsRune(s, '\\') {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); {
		if s[i] == '\\' && i+3 < len(s) &&
			s[i+1] >= '0' && s[i+1] <= '7' &&
			s[i+2] >= '0' && s[i+2] <= '7' &&
			s[i+3] >= '0' && s[i+3] <= '7' {
			v, err := strconv.ParseUint(s[i+1:i+4], 8, 8)
			if err == nil {
				b.WriteByte(byte(v))
				i += 4
				continue
			}
		}
		b.WriteByte(s[i])
		i++
	}
	return b.String()
}

type diskIOSnapshot struct {
	readBytes  uint64
	writeBytes uint64
}

// discoverMounts reads /proc/1/mountinfo (or /proc/mounts) and returns deduplicated non-pseudo mount points.
func discoverMounts(procDir string, configuredDisks []string, excludeFS []string) ([]string, error) {
	if len(configuredDisks) > 0 {
		return append([]string(nil), configuredDisks...), nil
	}

	excludes := make(map[string]struct{}, len(defaultExcludeFS)+len(excludeFS))
	for k := range defaultExcludeFS {
		excludes[k] = struct{}{}
	}
	for _, fs := range excludeFS {
		excludes[strings.ToLower(strings.TrimSpace(fs))] = struct{}{}
	}

	// Try /proc/1/mountinfo first, then /proc/mounts
	mountinfoPath := filepath.Join(procDir, "1", "mountinfo")
	if _, err := os.Stat(mountinfoPath); os.IsNotExist(err) {
		mountinfoPath = filepath.Join(procDir, "mountinfo")
	}

	if _, err := os.Stat(mountinfoPath); err == nil {
		return parseMountinfo(mountinfoPath, excludes)
	}

	mountsPath := filepath.Join(procDir, "mounts")
	if _, err := os.Stat(mountsPath); err == nil {
		return parseMounts(mountsPath, excludes)
	}

	// Fallback to root
	return []string{"/"}, nil
}

func parseMountinfo(path string, excludes map[string]struct{}) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open mountinfo: %w", err)
	}
	defer f.Close()

	// Map majorMinor -> shortest mountpoint
	devMap := make(map[string]string)
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		fields := strings.Fields(line)
		if len(fields) < 7 {
			continue
		}

		majorMinor := fields[2]
		mountPoint := unescapeMountPath(fields[4])

		// Find separator "-"
		hyphenIdx := -1
		for i := 6; i < len(fields); i++ {
			if fields[i] == "-" {
				hyphenIdx = i
				break
			}
		}
		if hyphenIdx == -1 || hyphenIdx+1 >= len(fields) {
			continue
		}

		fsType := strings.ToLower(fields[hyphenIdx+1])
		if mountPoint != "/" {
			if _, excluded := excludes[fsType]; excluded {
				continue
			}
		}

		if existing, exists := devMap[majorMinor]; !exists {
			devMap[majorMinor] = mountPoint
		} else if len(mountPoint) < len(existing) {
			devMap[majorMinor] = mountPoint
		}
	}

	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("scan mountinfo: %w", err)
	}

	mounts := make([]string, 0, len(devMap))
	for _, m := range devMap {
		mounts = append(mounts, m)
	}
	if len(mounts) == 0 {
		mounts = append(mounts, "/")
	}
	return mounts, nil
}

func parseMounts(path string, excludes map[string]struct{}) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open mounts: %w", err)
	}
	defer f.Close()

	devMap := make(map[string]string)
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		fields := strings.Fields(line)
		if len(fields) < 3 {
			continue
		}

		dev := fields[0]
		mountPoint := unescapeMountPath(fields[1])
		fsType := strings.ToLower(fields[2])

		if mountPoint != "/" {
			if _, excluded := excludes[fsType]; excluded {
				continue
			}
		}

		if existing, exists := devMap[dev]; !exists {
			devMap[dev] = mountPoint
		} else if len(mountPoint) < len(existing) {
			devMap[dev] = mountPoint
		}
	}

	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("scan mounts: %w", err)
	}

	mounts := make([]string, 0, len(devMap))
	for _, m := range devMap {
		mounts = append(mounts, m)
	}
	if len(mounts) == 0 {
		mounts = append(mounts, "/")
	}
	return mounts, nil
}

// statfsTimeout bounds each statfs call so a hung network mount is skipped.
var statfsTimeout = 2 * time.Second

var (
	statfsInFlightMu sync.Mutex
	statfsInFlight   = make(map[string]struct{})
)

// statfsWithTimeout runs statfsFunc in a goroutine bounded by statfsTimeout and
// skips paths that already have a hanging call in flight.
func statfsWithTimeout(ctx context.Context, path string) (StatfsData, error) {
	statfsInFlightMu.Lock()
	if _, busy := statfsInFlight[path]; busy {
		statfsInFlightMu.Unlock()
		return StatfsData{}, fmt.Errorf("statfs %s already in flight", path)
	}
	statfsInFlight[path] = struct{}{}
	statfsInFlightMu.Unlock()

	type result struct {
		data StatfsData
		err  error
	}
	ch := make(chan result, 1)
	go func() {
		defer func() {
			statfsInFlightMu.Lock()
			delete(statfsInFlight, path)
			statfsInFlightMu.Unlock()
		}()
		data, err := statfsFunc(path)
		ch <- result{data: data, err: err}
	}()

	timer := time.NewTimer(statfsTimeout)
	defer timer.Stop()

	select {
	case res := <-ch:
		return res.data, res.err
	case <-timer.C:
		return StatfsData{}, fmt.Errorf("statfs %s timed out", path)
	case <-ctx.Done():
		return StatfsData{}, ctx.Err()
	}
}

// readDiskSpace inspects filesystem space for mounts using statfs.
func readDiskSpace(ctx context.Context, mounts []string, hostRoot string, now int64) []model.MetricSample {
	var samples []model.MetricSample
	for _, mount := range mounts {
		targetPath := mount
		if hostRoot != "" && hostRoot != "/" {
			targetPath = filepath.Join(hostRoot, mount)
		}

		stat, err := statfsWithTimeout(ctx, targetPath)
		if err != nil {
			continue
		}

		totalBytes := stat.Blocks * stat.Bsize
		availBytes := stat.Bavail * stat.Bsize
		var usedBytes uint64
		if stat.Blocks >= stat.Bfree {
			usedBytes = (stat.Blocks - stat.Bfree) * stat.Bsize
		}

		var usedPct float64
		denom := usedBytes + availBytes
		if denom > 0 {
			usedPct = (float64(usedBytes) / float64(denom)) * 100.0
		}

		entity := "disk:" + mount
		samples = append(samples,
			model.MetricSample{Entity: entity, Metric: "disk_total_bytes", TS: now, Value: float64(totalBytes)},
			model.MetricSample{Entity: entity, Metric: "disk_avail_bytes", TS: now, Value: float64(availBytes)},
			model.MetricSample{Entity: entity, Metric: "disk_used_bytes", TS: now, Value: float64(usedBytes)},
			model.MetricSample{Entity: entity, Metric: "disk_used_pct", TS: now, Value: usedPct},
		)
	}
	return samples
}

// readDiskIO parses /proc/diskstats and returns total read and write bytes across
// whole physical devices, falling back to md/dm volumes when no raw disk is listed.
func readDiskIO(procDir string) (diskIOSnapshot, error) {
	path := filepath.Join(procDir, "diskstats")
	f, err := os.Open(path)
	if err != nil {
		return diskIOSnapshot{}, fmt.Errorf("open diskstats: %w", err)
	}
	defer f.Close()

	var raw, logical diskIOSnapshot
	var matchedRaw bool
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		fields := strings.Fields(line)
		if len(fields) < 10 {
			continue
		}

		devName := fields[2]
		isRaw := physicalDiskRe.MatchString(devName)
		isLogical := logicalDiskRe.MatchString(devName)
		if !isRaw && !isLogical {
			continue
		}

		// Field 5: sectors read (index 5)
		// Field 9: sectors written (index 9)
		sectorsRead, err1 := strconv.ParseUint(fields[5], 10, 64)
		sectorsWritten, err2 := strconv.ParseUint(fields[9], 10, 64)
		if err1 != nil || err2 != nil {
			continue
		}

		if isRaw {
			matchedRaw = true
			raw.readBytes += sectorsRead * 512
			raw.writeBytes += sectorsWritten * 512
		} else {
			logical.readBytes += sectorsRead * 512
			logical.writeBytes += sectorsWritten * 512
		}
	}

	if err := scanner.Err(); err != nil {
		return diskIOSnapshot{}, fmt.Errorf("scan diskstats: %w", err)
	}
	if matchedRaw {
		return raw, nil
	}
	return logical, nil
}
