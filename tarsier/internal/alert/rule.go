package alert

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strings"
	"time"
)

// Condition models serialized in alert_rule.condition_json

// MetricCondition defines evaluation parameters for numeric metric thresholds.
type MetricCondition struct {
	Metric    string  `json:"metric"`   // e.g. "cpu_pct", "mem_used_pct", "disk_used_pct", "load1"
	Operator  string  `json:"operator"` // ">" | ">=" | "<" | "<=" | "=="
	Threshold float64 `json:"threshold"`
	NoDataSec int     `json:"no_data_sec,omitempty"` // 0 = disabled; >0 fires when no fresh sample for this many seconds
}

// LogCondition defines evaluation parameters for streaming log pattern matches.
type LogCondition struct {
	Pattern    string `json:"pattern"` // Substring or regex pattern (max 512 bytes)
	IsRegex    bool   `json:"is_regex"`
	IgnoreCase bool   `json:"ignore_case"`
	MinLevel   uint8  `json:"min_level"`  // 0=any, 1=debug, 2=info, 3=warn, 4=error, 5=fatal
	Threshold  int    `json:"threshold"`  // Match count >= Threshold within WindowSec (1..10000)
	WindowSec  int    `json:"window_sec"` // Sliding window duration (10..86400s)
}

// ContainerCondition defines evaluation parameters for Docker container lifecycle events.
type ContainerCondition struct {
	Events    []string `json:"events"`     // Subset of ["die", "oom", "stop", "restart", "down"]
	Threshold int      `json:"threshold"`  // e.g. >= 3 restarts within WindowSec (default 1)
	WindowSec int      `json:"window_sec"` // e.g. 300s (0 for immediate single-event triggers like OOM)
}

// AlertRule represents a persistent alert rule in config.db.
type AlertRule struct {
	ID             int64     `json:"id"`
	Name           string    `json:"name"`
	Kind           string    `json:"kind"` // "metric" | "log" | "container"
	Enabled        bool      `json:"enabled"`
	Severity       string    `json:"severity"` // "info" | "warning" | "critical"
	Target         string    `json:"target"`   // e.g. "host", "disk:*", "container:*", "*", "source-name"
	ConditionJSON  string    `json:"condition_json"`
	ForSec         int       `json:"for_sec"`      // 0..86400
	CooldownSec    int       `json:"cooldown_sec"` // 0..604800 (0 = notify once per incident, no repeat; default 300)
	Channels       []string  `json:"channels"`     // subset of {"email", "discord"}
	NotifyRecovery bool      `json:"notify_recovery"`
	CreatedAt      time.Time `json:"created_at"`
	UpdatedAt      time.Time `json:"updated_at"`
	// ChannelWarnings is computed per API response and never persisted.
	ChannelWarnings []string `json:"channel_warnings,omitempty"`
}

// CompiledRule encapsulates an AlertRule with pre-compiled matchers and condition structs.
type CompiledRule struct {
	AlertRule
	MetricCond    *MetricCondition
	LogCond       *LogCondition
	ContainerCond *ContainerCondition
	Regex         *regexp.Regexp
	ByteNeedle    []byte
	MatchesTarget func(target string) bool
	MatchLogLine  func(line []byte) bool
}

// Allowed values and limits
const (
	MaxRuleNameLen  = 120
	MaxPatternLen   = 512
	MaxForSec       = 86400  // 24 hours
	MaxCooldownSec  = 604800 // 7 days
	MaxRulesCount   = 250
	MaxLogThreshold = 10000
	MinLogWindowSec = 10
	MaxLogWindowSec = 86400
)

var (
	validKinds      = map[string]bool{"metric": true, "log": true, "container": true}
	validSeverities = map[string]bool{"info": true, "warning": true, "critical": true}
	validOperators  = map[string]bool{">": true, ">=": true, "<": true, "<=": true, "==": true}
	validChannels   = map[string]bool{"email": true, "discord": true}
	validEvents     = map[string]bool{"die": true, "oom": true, "stop": true, "restart": true, "down": true}

	percentageMetrics = map[string]bool{
		"cpu_pct":       true,
		"mem_pct":       true,
		"mem_used_pct":  true,
		"disk_used_pct": true,
	}
	nonNegativeMetrics = map[string]bool{
		"mem_total":                   true,
		"mem_available":               true,
		"mem_used":                    true,
		"mem_cached":                  true,
		"mem_limit":                   true,
		"swap_total":                  true,
		"swap_used":                   true,
		"disk_total_bytes":            true,
		"disk_avail_bytes":            true,
		"disk_used_bytes":             true,
		"disk_read_bps":               true,
		"disk_write_bps":              true,
		"blk_read_bps":                true,
		"blk_write_bps":               true,
		"net_rx_bps":                  true,
		"net_tx_bps":                  true,
		"load_1m":                     true,
		"load_5m":                     true,
		"load_15m":                    true,
		"log_evaluator_dropped_total": true,
	}
)

// ValidateRuleWrite enforces write-time threshold bounds on metric alert rules.
// It is called only from RuleStore.CreateRule and RuleStore.UpdateRule so legacy
// rules already stored in config.db still compile and load on RuleCache.Reload.
func ValidateRuleWrite(r AlertRule) error {
	if strings.ToLower(strings.TrimSpace(r.Kind)) != "metric" {
		return nil
	}

	var mc MetricCondition
	if err := json.Unmarshal([]byte(r.ConditionJSON), &mc); err != nil {
		return fmt.Errorf("invalid metric condition JSON: %w", err)
	}

	rawMetric := strings.TrimSpace(mc.Metric)
	if rawMetric == "" {
		return errors.New("metric condition: metric name cannot be empty")
	}

	return validateMetricThreshold(rawMetric, mc.Threshold)
}

func validateMetricThreshold(rawMetric string, threshold float64) error {
	if math.IsNaN(threshold) || math.IsInf(threshold, 0) {
		return fmt.Errorf("metric %q threshold must be a finite number", rawMetric)
	}

	norm := NormalizeMetricName(rawMetric)
	if percentageMetrics[norm] {
		if threshold < 0 || threshold > 100 {
			return fmt.Errorf("metric %q threshold %g out of range: must be between 0 and 100", rawMetric, threshold)
		}
		return nil
	}

	if nonNegativeMetrics[norm] {
		if threshold < 0 {
			return fmt.Errorf("metric %q threshold %g out of range: must be >= 0", rawMetric, threshold)
		}
		return nil
	}

	return fmt.Errorf("unknown metric %q", rawMetric)
}

// CompileRule strictly validates an AlertRule and prepares zero-alloc/pre-compiled matchers.
func CompileRule(r AlertRule) (*CompiledRule, error) {
	name := strings.TrimSpace(r.Name)
	if name == "" {
		return nil, errors.New("rule name cannot be empty")
	}
	if len(name) > MaxRuleNameLen {
		return nil, fmt.Errorf("rule name exceeds maximum length of %d chars", MaxRuleNameLen)
	}

	kind := strings.ToLower(strings.TrimSpace(r.Kind))
	if !validKinds[kind] {
		return nil, fmt.Errorf("invalid rule kind %q; must be 'metric', 'log', or 'container'", r.Kind)
	}

	severity := strings.ToLower(strings.TrimSpace(r.Severity))
	if !validSeverities[severity] {
		return nil, fmt.Errorf("invalid severity %q; must be 'info', 'warning', or 'critical'", r.Severity)
	}

	target := strings.TrimSpace(r.Target)
	if target == "" {
		return nil, errors.New("target cannot be empty")
	}

	if r.ForSec < 0 || r.ForSec > MaxForSec {
		return nil, fmt.Errorf("for_sec %d out of range (0..%d seconds / 24 hours)", r.ForSec, MaxForSec)
	}

	if r.CooldownSec < 0 || r.CooldownSec > MaxCooldownSec {
		return nil, fmt.Errorf("cooldown_sec %d out of range (0..%d seconds / 7 days)", r.CooldownSec, MaxCooldownSec)
	}

	if len(r.Channels) == 0 {
		return nil, errors.New("at least one notification channel must be specified")
	}

	cleanChannels := make([]string, 0, len(r.Channels))
	seenCh := make(map[string]bool)
	for _, ch := range r.Channels {
		chNorm := strings.ToLower(strings.TrimSpace(ch))
		if !validChannels[chNorm] {
			return nil, fmt.Errorf("unsupported notification channel %q; must be 'email' or 'discord'", ch)
		}
		if !seenCh[chNorm] {
			seenCh[chNorm] = true
			cleanChannels = append(cleanChannels, chNorm)
		}
	}

	compiled := &CompiledRule{
		AlertRule: r,
	}
	compiled.Name = name
	compiled.Kind = kind
	compiled.Severity = severity
	compiled.Target = target
	compiled.Channels = cleanChannels

	// Pre-compile target matcher
	compiled.MatchesTarget = buildTargetMatcher(target)

	// Validate & compile condition by kind
	switch kind {
	case "metric":
		var mc MetricCondition
		if err := json.Unmarshal([]byte(r.ConditionJSON), &mc); err != nil {
			return nil, fmt.Errorf("invalid metric condition JSON: %w", err)
		}
		mc.Metric = strings.TrimSpace(mc.Metric)
		if mc.Metric == "" {
			return nil, errors.New("metric condition: metric name cannot be empty")
		}
		if !validOperators[mc.Operator] {
			return nil, fmt.Errorf("metric condition: invalid operator %q", mc.Operator)
		}
		if mc.NoDataSec < 0 || mc.NoDataSec > MaxForSec {
			return nil, fmt.Errorf("metric condition: no_data_sec %d out of range (0..%d)", mc.NoDataSec, MaxForSec)
		}
		compiled.MetricCond = &mc

	case "log":
		var lc LogCondition
		if err := json.Unmarshal([]byte(r.ConditionJSON), &lc); err != nil {
			return nil, fmt.Errorf("invalid log condition JSON: %w", err)
		}
		if len(lc.Pattern) == 0 {
			return nil, errors.New("log condition: pattern cannot be empty")
		}
		if len(lc.Pattern) > MaxPatternLen {
			return nil, fmt.Errorf("log condition: pattern exceeds maximum length of %d bytes", MaxPatternLen)
		}
		if lc.Threshold < 1 || lc.Threshold > MaxLogThreshold {
			return nil, fmt.Errorf("log condition: threshold %d out of range (1..%d)", lc.Threshold, MaxLogThreshold)
		}
		if lc.WindowSec < MinLogWindowSec || lc.WindowSec > MaxLogWindowSec {
			return nil, fmt.Errorf("log condition: window_sec %d out of range (%d..%d)", lc.WindowSec, MinLogWindowSec, MaxLogWindowSec)
		}
		if lc.MinLevel > 5 {
			return nil, fmt.Errorf("log condition: min_level %d out of range (0..5)", lc.MinLevel)
		}

		if lc.IsRegex {
			pat := lc.Pattern
			if lc.IgnoreCase && !strings.HasPrefix(pat, "(?i)") {
				pat = "(?i)" + pat
			}
			re, err := regexp.Compile(pat)
			if err != nil {
				return nil, fmt.Errorf("log condition: invalid regex pattern %q: %w", lc.Pattern, err)
			}
			compiled.Regex = re
			compiled.MatchLogLine = func(line []byte) bool {
				return re.Match(line)
			}
		} else {
			needle := []byte(lc.Pattern)
			if lc.IgnoreCase {
				lowerNeedle := bytes.ToLower(needle)
				compiled.ByteNeedle = lowerNeedle
				compiled.MatchLogLine = func(line []byte) bool {
					return bytes.Contains(bytes.ToLower(line), lowerNeedle)
				}
			} else {
				compiled.ByteNeedle = needle
				compiled.MatchLogLine = func(line []byte) bool {
					return bytes.Contains(line, needle)
				}
			}
		}
		compiled.LogCond = &lc

	case "container":
		var cc ContainerCondition
		if err := json.Unmarshal([]byte(r.ConditionJSON), &cc); err != nil {
			return nil, fmt.Errorf("invalid container condition JSON: %w", err)
		}
		if len(cc.Events) == 0 {
			return nil, errors.New("container condition: events list cannot be empty")
		}
		cleanEvents := make([]string, 0, len(cc.Events))
		seenEv := make(map[string]bool)
		for _, ev := range cc.Events {
			evNorm := strings.ToLower(strings.TrimSpace(ev))
			if !validEvents[evNorm] {
				return nil, fmt.Errorf("container condition: invalid event %q; must be one of die, oom, stop, restart, down", ev)
			}
			if !seenEv[evNorm] {
				seenEv[evNorm] = true
				cleanEvents = append(cleanEvents, evNorm)
			}
		}
		cc.Events = cleanEvents
		if cc.Threshold < 1 {
			cc.Threshold = 1
		}
		if cc.WindowSec < 0 || cc.WindowSec > MaxLogWindowSec {
			return nil, fmt.Errorf("container condition: window_sec %d out of range (0..%d)", cc.WindowSec, MaxLogWindowSec)
		}
		compiled.ContainerCond = &cc
	}

	return compiled, nil
}

func buildTargetMatcher(target string) func(string) bool {
	if target == "*" {
		return func(string) bool { return true }
	}
	if strings.HasSuffix(target, ":*") {
		prefix := strings.TrimSuffix(target, "*")
		return func(actual string) bool {
			return strings.HasPrefix(actual, prefix)
		}
	}
	if strings.HasSuffix(target, "*") {
		prefix := strings.TrimSuffix(target, "*")
		return func(actual string) bool {
			if strings.HasPrefix(actual, prefix) {
				return true
			}
			if strings.HasPrefix(actual, "container:") && strings.HasPrefix(strings.TrimPrefix(actual, "container:"), prefix) {
				return true
			}
			return false
		}
	}
	return func(actual string) bool {
		if actual == target {
			return true
		}
		if strings.HasPrefix(actual, "container:") && strings.TrimPrefix(actual, "container:") == target {
			return true
		}
		return false
	}
}
