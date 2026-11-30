package alert

import (
	"context"
	"fmt"
	"log"
	"sort"
	"sync"
	"sync/atomic"
)

// RuleSet represents an immutable snapshot of all active compiled alert rules.
type RuleSet struct {
	Version        uint64
	All            []*CompiledRule
	ByID           map[int64]*CompiledRule
	MetricRules    []*CompiledRule // Enabled only
	LogRules       []*CompiledRule // Enabled only
	ContainerRules []*CompiledRule // Enabled only
}

// RuleCacheOption provides configuration options for RuleCache.
type RuleCacheOption func(*RuleCache)

// WithOnSwap registers a callback invoked whenever a new RuleSet snapshot is atomically installed.
func WithOnSwap(fn func(oldSet, newSet *RuleSet)) RuleCacheOption {
	return func(c *RuleCache) {
		if fn != nil {
			c.onSwaps = append(c.onSwaps, fn)
		}
	}
}

// RuleCache manages an atomic in-memory snapshot of compiled alert rules.
type RuleCache struct {
	store    *RuleStore
	current  atomic.Pointer[RuleSet]
	reloadMu sync.Mutex
	onSwaps  []func(oldSet, newSet *RuleSet)
}

// NewRuleCache creates a new RuleCache initialized with an empty RuleSet snapshot.
func NewRuleCache(store *RuleStore, opts ...RuleCacheOption) *RuleCache {
	c := &RuleCache{
		store: store,
	}

	for _, opt := range opts {
		opt(c)
	}

	emptySet := &RuleSet{
		Version:        0,
		All:            []*CompiledRule{},
		ByID:           make(map[int64]*CompiledRule),
		MetricRules:    []*CompiledRule{},
		LogRules:       []*CompiledRule{},
		ContainerRules: []*CompiledRule{},
	}
	c.current.Store(emptySet)

	return c
}

// SetOnSwap replaces all swap callbacks with fn (or clears them if fn is nil).
func (c *RuleCache) SetOnSwap(fn func(oldSet, newSet *RuleSet)) {
	c.reloadMu.Lock()
	defer c.reloadMu.Unlock()
	if fn == nil {
		c.onSwaps = nil
		return
	}
	c.onSwaps = []func(oldSet, newSet *RuleSet){fn}
}

// AddOnSwap appends a callback invoked whenever a new RuleSet is installed.
func (c *RuleCache) AddOnSwap(fn func(oldSet, newSet *RuleSet)) {
	if fn == nil {
		return
	}
	c.reloadMu.Lock()
	defer c.reloadMu.Unlock()
	c.onSwaps = append(c.onSwaps, fn)
}

// Snapshot returns the current immutable RuleSet in a single lock-free atomic load.
func (c *RuleCache) Snapshot() *RuleSet {
	return c.current.Load()
}

// Reload reads all rules from config.db, compiles them, and atomically swaps the active snapshot.
func (c *RuleCache) Reload(ctx context.Context) error {
	c.reloadMu.Lock()
	defer c.reloadMu.Unlock()

	rawRules, err := c.store.ListRules(ctx)
	if err != nil {
		return fmt.Errorf("list rules from store: %w", err)
	}

	oldSet := c.current.Load()
	newVersion := uint64(1)
	if oldSet != nil {
		newVersion = oldSet.Version + 1
	}

	newSet := &RuleSet{
		Version:        newVersion,
		All:            make([]*CompiledRule, 0, len(rawRules)),
		ByID:           make(map[int64]*CompiledRule, len(rawRules)),
		MetricRules:    make([]*CompiledRule, 0),
		LogRules:       make([]*CompiledRule, 0),
		ContainerRules: make([]*CompiledRule, 0),
	}

	for _, raw := range rawRules {
		compiled, compErr := CompileRule(raw)
		if compErr != nil {
			log.Printf("[alert] skipping uncompilable rule id=%d name=%q: %v", raw.ID, raw.Name, compErr)
			continue
		}

		newSet.All = append(newSet.All, compiled)
		newSet.ByID[compiled.ID] = compiled

		if compiled.Enabled {
			switch compiled.Kind {
			case "metric":
				newSet.MetricRules = append(newSet.MetricRules, compiled)
			case "log":
				newSet.LogRules = append(newSet.LogRules, compiled)
			case "container":
				newSet.ContainerRules = append(newSet.ContainerRules, compiled)
			}
		}
	}

	c.current.Store(newSet)

	for _, fn := range c.onSwaps {
		fn(oldSet, newSet)
	}

	return nil
}

// RuleIDsToPurge returns rule IDs from oldSet that were deleted, disabled, or modified in newSet.
func RuleIDsToPurge(oldSet, newSet *RuleSet) []int64 {
	if oldSet == nil || len(oldSet.ByID) == 0 {
		return nil
	}

	var ids []int64
	for id, oldRule := range oldSet.ByID {
		if newSet == nil {
			ids = append(ids, id)
			continue
		}
		newRule, exists := newSet.ByID[id]
		if !exists || newRule == nil || !newRule.Enabled || ruleChanged(oldRule, newRule) {
			ids = append(ids, id)
		}
	}

	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

func ruleChanged(oldRule, newRule *CompiledRule) bool {
	if oldRule == nil || newRule == nil {
		return oldRule != newRule
	}
	return !newRule.UpdatedAt.Equal(oldRule.UpdatedAt) ||
		newRule.Kind != oldRule.Kind ||
		newRule.ForSec != oldRule.ForSec ||
		newRule.CooldownSec != oldRule.CooldownSec ||
		newRule.Severity != oldRule.Severity ||
		newRule.Target != oldRule.Target ||
		newRule.ConditionJSON != oldRule.ConditionJSON
}
