package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/dale-tomson/Tarsier/internal/alert"
	"github.com/dale-tomson/Tarsier/internal/auth"
	"github.com/dale-tomson/Tarsier/internal/logs"
)

const (
	previewTimeout           = 10 * time.Second
	maxPreviewMatchedTargets = 25
)

// RulePreviewRequest describes the parameters for live dry-run evaluation.
type RulePreviewRequest struct {
	Kind          string   `json:"kind"`
	Target        string   `json:"target"`
	Severity      string   `json:"severity"`
	ConditionJSON string   `json:"condition_json"`
	ForSec        int      `json:"for_sec"`
	Channels      []string `json:"channels"`
}

// RulePreviewResponse captures the live evaluation outcome.
type RulePreviewResponse struct {
	WouldFireNow     bool            `json:"would_fire_now"`
	MatchedTargets   []MatchedTarget `json:"matched_targets"`
	RecentMatches24h int             `json:"recent_matches_24h"`
	SampleLines      []string        `json:"sample_lines"`
}

// MatchedTarget represents a specific target matching preview criteria right now.
type MatchedTarget struct {
	Target  string  `json:"target"`
	Value   float64 `json:"value"`
	Summary string  `json:"summary"`
}

func (s *Server) handlePreviewRule(w http.ResponseWriter, r *http.Request) {
	var req RulePreviewRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		auth.WriteJSONError(w, http.StatusBadRequest, "invalid_json", "malformed request payload")
		return
	}

	rule := alert.AlertRule{
		Name:          "preview-test",
		Kind:          req.Kind,
		Enabled:       true,
		Severity:      req.Severity,
		Target:        req.Target,
		ConditionJSON: req.ConditionJSON,
		ForSec:        req.ForSec,
		Channels:      req.Channels,
	}
	if len(rule.Channels) == 0 {
		rule.Channels = []string{"discord"}
	}

	compiled, err := alert.CompileRule(rule)
	if err != nil {
		auth.WriteJSONError(w, http.StatusBadRequest, "invalid_rule", err.Error())
		return
	}

	resp := RulePreviewResponse{
		MatchedTargets: []MatchedTarget{},
		SampleLines:    []string{},
	}

	ctx, cancel := context.WithTimeout(r.Context(), previewTimeout)
	defer cancel()

	switch compiled.Kind {
	case "metric":
		s.previewMetricRule(ctx, &resp, compiled)
	case "log":
		s.previewLogRule(ctx, &resp, compiled)
	case "container":
		s.previewContainerRule(ctx, &resp, compiled)
	}

	if err := ctx.Err(); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			auth.WriteJSONError(w, http.StatusGatewayTimeout, "preview_timeout", "rule preview timed out")
			return
		}
		auth.WriteJSONError(w, http.StatusRequestTimeout, "preview_canceled", "rule preview canceled")
		return
	}

	auth.WriteJSON(w, http.StatusOK, resp)
}

func (s *Server) previewMetricRule(ctx context.Context, resp *RulePreviewResponse, compiled *alert.CompiledRule) {
	if ctx.Err() != nil || s.hotCache == nil || compiled.MetricCond == nil {
		return
	}

	cond := compiled.MetricCond
	metric := alert.NormalizeMetricName(cond.Metric)
	var targets []string
	if compiled.Target == "host" {
		targets = []string{"host"}
	} else {
		seen := make(map[string]struct{})
		for _, ent := range s.hotCache.EntitiesWithMetric(metric) {
			if ctx.Err() != nil {
				return
			}
			if compiled.MatchesTarget(ent) {
				if _, ok := seen[ent]; !ok {
					seen[ent] = struct{}{}
					targets = append(targets, ent)
				}
			}
		}
		if metric != cond.Metric {
			for _, ent := range s.hotCache.EntitiesWithMetric(cond.Metric) {
				if ctx.Err() != nil {
					return
				}
				if compiled.MatchesTarget(ent) {
					if _, ok := seen[ent]; !ok {
						seen[ent] = struct{}{}
						targets = append(targets, ent)
					}
				}
			}
		}
		sort.Strings(targets)
	}

	if len(targets) == 0 {
		resp.SampleLines = append(resp.SampleLines, fmt.Sprintf("No active telemetry found for target %q with metric %q in HotCache", compiled.Target, metric))
		return
	}

	nowSec := time.Now().UTC().Unix()
	var liveTargetsCount int
	var totalMatched int
	for _, target := range targets {
		if ctx.Err() != nil {
			return
		}
		pt, ok := s.hotCache.GetLatest(target, metric)
		if !ok && metric != cond.Metric {
			pt, ok = s.hotCache.GetLatest(target, cond.Metric)
		}
		if !ok || (nowSec-pt.TS > 120) {
			continue
		}
		liveTargetsCount++

		breached := false
		switch cond.Operator {
		case ">":
			breached = pt.Value > cond.Threshold
		case ">=":
			breached = pt.Value >= cond.Threshold
		case "<":
			breached = pt.Value < cond.Threshold
		case "<=":
			breached = pt.Value <= cond.Threshold
		case "==":
			breached = pt.Value == cond.Threshold
		}

		if breached {
			resp.WouldFireNow = true
			totalMatched++
			if len(resp.MatchedTargets) < maxPreviewMatchedTargets {
				summary := fmt.Sprintf("%s %s is %.1f (%s %.1f)", target, metric, pt.Value, cond.Operator, cond.Threshold)
				if compiled.ForSec > 0 {
					summary = fmt.Sprintf("%s %s is %.1f (%s %.1f; requires %s sustained)",
						target, metric, pt.Value, cond.Operator, cond.Threshold, alert.FormatDuration(compiled.ForSec))
				}
				resp.MatchedTargets = append(resp.MatchedTargets, MatchedTarget{
					Target:  target,
					Value:   pt.Value,
					Summary: summary,
				})
			}
		}
	}

	if ctx.Err() != nil {
		return
	}

	if totalMatched > maxPreviewMatchedTargets {
		resp.SampleLines = append(resp.SampleLines, fmt.Sprintf("Matched targets truncated: showing %d of %d matching targets.", maxPreviewMatchedTargets, totalMatched))
	}

	if liveTargetsCount == 0 && len(resp.SampleLines) == 0 {
		resp.SampleLines = append(resp.SampleLines, fmt.Sprintf("Target matched %d entity(s), but no sample received within last 120s", len(targets)))
	}
}

func (s *Server) previewLogRule(ctx context.Context, resp *RulePreviewResponse, compiled *alert.CompiledRule) {
	if ctx.Err() != nil || s.tailCache == nil || compiled.LogCond == nil || s.configDB == nil {
		return
	}

	sids := s.tailCache.SourceIDs()
	if len(sids) == 0 {
		return
	}

	type sourceIdentity struct {
		kind string
		name string
	}
	sources := make(map[int64]sourceIdentity, len(sids))
	rows, err := s.configDB.QueryRO().QueryContext(ctx, "SELECT id, kind, name FROM source")
	if err != nil {
		return
	}
	for rows.Next() {
		if ctx.Err() != nil {
			_ = rows.Close()
			return
		}
		var id int64
		var kind, name string
		if scanErr := rows.Scan(&id, &kind, &name); scanErr == nil {
			sources[id] = sourceIdentity{kind: kind, name: name}
		}
	}
	rowsErr := rows.Err()
	_ = rows.Close()
	if rowsErr != nil || ctx.Err() != nil {
		return
	}

	type matchedSource struct {
		id         int64
		targetName string
	}
	matchedSources := make([]matchedSource, 0, len(sids))
	for _, sid := range sids {
		if ctx.Err() != nil {
			return
		}
		src, ok := sources[sid]
		if !ok {
			continue
		}
		targetName := src.kind + ":" + src.name
		if !compiled.MatchesTarget(targetName) && !compiled.MatchesTarget(src.name) {
			continue
		}
		matchedSources = append(matchedSources, matchedSource{
			id:         sid,
			targetName: targetName,
		})
	}
	sort.Slice(matchedSources, func(i, j int) bool {
		if matchedSources[i].targetName != matchedSources[j].targetName {
			return matchedSources[i].targetName < matchedSources[j].targetName
		}
		return matchedSources[i].id < matchedSources[j].id
	})

	cond := compiled.LogCond
	totalMatches := 0
	totalMatchedTargets := 0
	nowNano := time.Now().UTC().UnixNano()
	windowCutoffNano := nowNano - int64(cond.WindowSec)*int64(time.Second)

	for _, src := range matchedSources {
		if ctx.Err() != nil {
			return
		}
		res := s.tailCache.QueryTail(logs.TailQuery{SourceID: src.id, Limit: 200})
		windowHits := 0
		for _, entry := range res.Entries {
			if ctx.Err() != nil {
				return
			}
			if cond.MinLevel > 0 && uint8(entry.Level) < cond.MinLevel {
				continue
			}
			lineBytes := []byte(entry.Line)
			if compiled.MatchLogLine(lineBytes) {
				totalMatches++
				if len(resp.SampleLines) < 5 {
					lineStr := entry.Line
					if len(lineStr) > 256 {
						lineStr = lineStr[:256] + "..."
					}
					resp.SampleLines = append(resp.SampleLines, lineStr)
				}
				if entry.TS >= windowCutoffNano {
					windowHits++
				}
			}
		}

		if windowHits >= cond.Threshold {
			resp.WouldFireNow = true
			totalMatchedTargets++
			if len(resp.MatchedTargets) < maxPreviewMatchedTargets {
				summary := fmt.Sprintf("%s matched %q %d times in last %ds (threshold: %d)",
					src.targetName, cond.Pattern, windowHits, cond.WindowSec, cond.Threshold)
				if compiled.ForSec > 0 {
					summary += fmt.Sprintf("; requires %s sustained", alert.FormatDuration(compiled.ForSec))
				}
				resp.MatchedTargets = append(resp.MatchedTargets, MatchedTarget{
					Target:  src.targetName,
					Value:   float64(windowHits),
					Summary: summary,
				})
			}
		}
	}

	if ctx.Err() != nil {
		return
	}

	resp.RecentMatches24h = totalMatches
	if totalMatchedTargets > maxPreviewMatchedTargets {
		resp.SampleLines = append(resp.SampleLines, fmt.Sprintf("Matched targets truncated: showing %d of %d matching targets.", maxPreviewMatchedTargets, totalMatchedTargets))
	}
}

func (s *Server) previewContainerRule(ctx context.Context, resp *RulePreviewResponse, compiled *alert.CompiledRule) {
	if ctx.Err() != nil || s.configDB == nil || compiled.ContainerCond == nil {
		return
	}

	cond := compiled.ContainerCond
	nowSec := time.Now().UTC().Unix()
	sinceSec := nowSec - 86400

	query := `
		SELECT ce.type, ce.detail, c.name
		FROM container_event ce
		JOIN container c ON c.id = ce.container_id
		WHERE ce.ts >= ?
		ORDER BY ce.ts DESC
		LIMIT 100
	`
	rows, qErr := s.configDB.QueryRO().QueryContext(ctx, query, sinceSec)
	if qErr != nil {
		return
	}
	defer rows.Close()

	matchedCount := 0
	for rows.Next() {
		if ctx.Err() != nil {
			return
		}
		var evType, detail, name string
		if err := rows.Scan(&evType, &detail, &name); err == nil {
			target := "container:" + name
			if compiled.MatchesTarget(target) || compiled.MatchesTarget(name) {
				for _, allowed := range cond.Events {
					if strings.EqualFold(allowed, evType) || (allowed == "down" && (evType == "die" || evType == "stop")) {
						matchedCount++
						break
					}
				}
			}
		}
	}
	if ctx.Err() != nil {
		return
	}
	resp.RecentMatches24h = matchedCount
	if matchedCount >= cond.Threshold {
		resp.WouldFireNow = true
	}
}
