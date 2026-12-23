package ingest

import (
	"errors"
	"fmt"
	"net/netip"
	"strings"
	"time"
)

const (
	// MaxSourceBytes is the maximum accepted source identifier length in bytes.
	MaxSourceBytes = 128
	// MaxPathBytes is the maximum accepted path length in bytes after query stripping.
	MaxPathBytes = 512
	// MaxUserAgentBytes is the maximum retained User-Agent length in bytes.
	MaxUserAgentBytes = 256
	// MaxFutureSkew is how far in the future a record timestamp may be.
	MaxFutureSkew = 5 * time.Minute
)

// Method codes stored in req_raw and aggregated request tables.
const (
	MethodOther   = 0
	MethodGet     = 1
	MethodPost    = 2
	MethodPut     = 3
	MethodPatch   = 4
	MethodDelete  = 5
	MethodHead    = 6
	MethodOptions = 7
)

// User-Agent family codes stored in aggregated request tables.
const (
	UAFamilyBrowser = 1
	UAFamilyMobile  = 2
	UAFamilyCLI     = 3
	UAFamilyBot     = 4
	UAFamilyOther   = 5
)

// Record is one request event accepted by the ingest endpoint.
type Record struct {
	TS         int64  `json:"ts"`
	Source     string `json:"source"`
	Method     string `json:"method"`
	Path       string `json:"path"`
	Status     int    `json:"status"`
	DurationMS int64  `json:"duration_ms"`
	IP         string `json:"ip"`
	UserAgent  string `json:"user_agent"`
}

// MethodCode maps an HTTP method to its stored integer code.
func MethodCode(method string) int {
	switch strings.ToUpper(method) {
	case "GET":
		return MethodGet
	case "POST":
		return MethodPost
	case "PUT":
		return MethodPut
	case "PATCH":
		return MethodPatch
	case "DELETE":
		return MethodDelete
	case "HEAD":
		return MethodHead
	case "OPTIONS":
		return MethodOptions
	default:
		return MethodOther
	}
}

// Validate normalizes r in place and rejects records outside accepted bounds.
func (r *Record) Validate(now time.Time, rawRetention time.Duration) error {
	if r.TS == 0 {
		r.TS = now.Unix()
	}
	if r.TS > now.Add(MaxFutureSkew).Unix() {
		return fmt.Errorf("ts %d is more than %s in the future", r.TS, MaxFutureSkew)
	}
	if rawRetention > 0 && r.TS < now.Add(-rawRetention).Unix() {
		return fmt.Errorf("ts %d is older than raw retention %s", r.TS, rawRetention)
	}

	if r.Source == "" {
		return errors.New("source is required")
	}
	if len(r.Source) > MaxSourceBytes {
		return fmt.Errorf("source exceeds %d bytes", MaxSourceBytes)
	}

	r.Method = strings.ToUpper(strings.TrimSpace(r.Method))

	if i := strings.IndexByte(r.Path, '?'); i >= 0 {
		r.Path = r.Path[:i]
	}
	if r.Path == "" {
		r.Path = "/"
	}
	if len(r.Path) > MaxPathBytes {
		return fmt.Errorf("path exceeds %d bytes", MaxPathBytes)
	}

	if r.Status < 100 || r.Status > 599 {
		return fmt.Errorf("status %d outside 100-599", r.Status)
	}
	if r.DurationMS < 0 {
		return fmt.Errorf("duration_ms %d is negative", r.DurationMS)
	}

	if r.IP != "" {
		addr, err := netip.ParseAddr(r.IP)
		if err != nil {
			return fmt.Errorf("invalid ip: %w", err)
		}
		r.IP = addr.String()
	}

	if len(r.UserAgent) > MaxUserAgentBytes {
		r.UserAgent = r.UserAgent[:MaxUserAgentBytes]
	}
	return nil
}
