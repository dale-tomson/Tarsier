package ingest

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// Dictionary kinds stored in req_dict.
const (
	KindSource  = 1
	KindRoute   = 2
	KindUALabel = 3
)

const (
	defaultMaxRoutes = 500
	maxSources       = 1000
	maxUALabels      = 5000

	overflowRoute   = "other"
	overflowUALabel = "other:unknown"
)

// ErrSourceLimit is returned when the source dictionary is full.
var ErrSourceLimit = errors.New("ingest: source dictionary limit reached")

// DictEntry is one pending req_dict row that must be persisted by the caller.
type DictEntry struct {
	ID       int64
	Kind     int
	SourceID int64
	Value    string
}

// Dict is a bounded, id-preserving interner for source, route, and User-Agent label strings.
// It is not safe for concurrent use; the worker owns it exclusively.
type Dict struct {
	maxSources  int
	maxRoutes   int
	maxUALabels int

	sources  map[string]int64
	routes   map[int64]map[string]int64
	uaLabels map[string]int64

	nextID  int64
	pending []DictEntry
}

// NewDict creates an empty dictionary bounded by the configured per-source route cap.
func NewDict(maxRoutes int) *Dict {
	return newDict(maxSources, maxRoutes, maxUALabels)
}

func newDict(maxSources, maxRoutes, maxUALabels int) *Dict {
	if maxRoutes <= 0 {
		maxRoutes = defaultMaxRoutes
	}
	if maxSources <= 0 {
		maxSources = 1
	}
	if maxUALabels <= 0 {
		maxUALabels = 1
	}
	return &Dict{
		maxSources:  maxSources,
		maxRoutes:   maxRoutes,
		maxUALabels: maxUALabels,
		sources:     make(map[string]int64),
		routes:      make(map[int64]map[string]int64),
		uaLabels:    make(map[string]int64),
		nextID:      1,
	}
}

// LoadDict rebuilds a dictionary from metrics.db so previously assigned ids stay stable.
// Rows beyond the configured caps are ignored.
func LoadDict(ctx context.Context, db *sql.DB, maxRoutes int) (*Dict, error) {
	d := NewDict(maxRoutes)
	rows, err := db.QueryContext(ctx, `SELECT id, kind, source_id, value FROM req_dict ORDER BY id ASC;`)
	if err != nil {
		return nil, fmt.Errorf("load req_dict: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var id int64
		var kind int
		var sourceID int64
		var value string
		if err := rows.Scan(&id, &kind, &sourceID, &value); err != nil {
			return nil, fmt.Errorf("scan req_dict: %w", err)
		}
		if id >= d.nextID {
			d.nextID = id + 1
		}
		switch kind {
		case KindSource:
			if _, ok := d.sources[value]; !ok && len(d.sources) < d.maxSources {
				d.sources[value] = id
			}
		case KindRoute:
			m := d.routes[sourceID]
			if _, ok := m[value]; ok || !d.routeFits(m, value) {
				continue
			}
			if m == nil {
				m = make(map[string]int64)
				d.routes[sourceID] = m
			}
			m[value] = id
		case KindUALabel:
			if _, ok := d.uaLabels[value]; ok || !d.uaLabelFits(value, len(d.uaLabels)) {
				continue
			}
			d.uaLabels[value] = id
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate req_dict: %w", err)
	}
	return d, nil
}

// routeFits reports whether value may be inserted into a source's route map of the given size.
// One slot is reserved for the overflow route so lookups can always fall back to it.
func (d *Dict) routeFits(m map[string]int64, value string) bool {
	if value == overflowRoute {
		return len(m) < d.maxRoutes
	}
	return len(m) < d.maxRoutes-1
}

func (d *Dict) uaLabelFits(value string, current int) bool {
	if value == overflowUALabel {
		return current < d.maxUALabels
	}
	return current < d.maxUALabels-1
}

// InternSource returns the stable id for source, allocating one if the cap allows.
func (d *Dict) InternSource(source string) (int64, error) {
	if id, ok := d.sources[source]; ok {
		return id, nil
	}
	if len(d.sources) >= d.maxSources {
		return 0, ErrSourceLimit
	}
	id := d.nextID
	d.nextID++
	d.sources[source] = id
	d.pending = append(d.pending, DictEntry{ID: id, Kind: KindSource, Value: source})
	return id, nil
}

// InternRoute returns the stable id for route within sourceID.
// Routes beyond maxRoutes map to the shared "other" route for that source.
func (d *Dict) InternRoute(sourceID int64, route []byte) int64 {
	m := d.routes[sourceID]
	if id, ok := m[string(route)]; ok {
		return id
	}
	key := string(route)
	if !d.routeFits(m, key) {
		key = overflowRoute
		if id, ok := m[key]; ok {
			return id
		}
	}
	if m == nil {
		m = make(map[string]int64)
		d.routes[sourceID] = m
	}
	id := d.nextID
	d.nextID++
	m[key] = id
	d.pending = append(d.pending, DictEntry{ID: id, Kind: KindRoute, SourceID: sourceID, Value: key})
	return id
}

// InternUALabel returns the stable id for a User-Agent label.
// Labels beyond maxUALabels map to "other:unknown".
func (d *Dict) InternUALabel(label []byte) int64 {
	if id, ok := d.uaLabels[string(label)]; ok {
		return id
	}
	key := string(label)
	if !d.uaLabelFits(key, len(d.uaLabels)) {
		key = overflowUALabel
		if id, ok := d.uaLabels[key]; ok {
			return id
		}
	}
	id := d.nextID
	d.nextID++
	d.uaLabels[key] = id
	d.pending = append(d.pending, DictEntry{ID: id, Kind: KindUALabel, Value: key})
	return id
}

// Pending returns dictionary rows allocated since creation or the last ClearPending.
func (d *Dict) Pending() []DictEntry {
	return d.pending
}

// ClearPending drops pending rows after they have been committed to req_dict.
func (d *Dict) ClearPending() {
	d.pending = nil
}
