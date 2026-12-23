package ingest

import (
	"strings"
	"testing"
	"time"
)

func TestMethodCode(t *testing.T) {
	cases := []struct {
		in   string
		want int
	}{
		{"GET", MethodGet},
		{"get", MethodGet},
		{"POST", MethodPost},
		{"PUT", MethodPut},
		{"PATCH", MethodPatch},
		{"DELETE", MethodDelete},
		{"HEAD", MethodHead},
		{"OPTIONS", MethodOptions},
		{"TRACE", MethodOther},
		{"", MethodOther},
	}
	for _, tc := range cases {
		if got := MethodCode(tc.in); got != tc.want {
			t.Errorf("MethodCode(%q) = %d, want %d", tc.in, got, tc.want)
		}
	}

	// Codes are part of the persisted schema contract.
	if MethodOther != 0 || MethodGet != 1 || MethodPost != 2 || MethodPut != 3 ||
		MethodPatch != 4 || MethodDelete != 5 || MethodHead != 6 || MethodOptions != 7 {
		t.Fatalf("method code constants changed")
	}
	if UAFamilyBrowser != 1 || UAFamilyMobile != 2 || UAFamilyCLI != 3 || UAFamilyBot != 4 || UAFamilyOther != 5 {
		t.Fatalf("UA family constants changed")
	}
}

func TestRecordValidate(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	retention := 7 * 24 * time.Hour

	base := func() Record {
		return Record{
			Source:     "checkout",
			Method:     "get",
			Path:       "/orders?page=2",
			Status:     200,
			DurationMS: 12,
			IP:         "192.0.2.10",
			UserAgent:  "curl/8.5.0",
		}
	}

	cases := []struct {
		name    string
		mutate  func(*Record)
		wantErr string
		check   func(*testing.T, Record)
	}{
		{
			name:   "valid record normalizes fields",
			mutate: func(r *Record) {},
			check: func(t *testing.T, r Record) {
				if r.TS != now.Unix() {
					t.Errorf("TS = %d, want %d", r.TS, now.Unix())
				}
				if r.Method != "GET" {
					t.Errorf("Method = %q, want GET", r.Method)
				}
				if r.Path != "/orders" {
					t.Errorf("Path = %q, want /orders", r.Path)
				}
				if r.IP != "192.0.2.10" {
					t.Errorf("IP = %q, want 192.0.2.10", r.IP)
				}
			},
		},
		{
			name:   "explicit timestamp preserved",
			mutate: func(r *Record) { r.TS = now.Unix() - 3600 },
			check: func(t *testing.T, r Record) {
				if r.TS != now.Unix()-3600 {
					t.Errorf("TS = %d, want %d", r.TS, now.Unix()-3600)
				}
			},
		},
		{
			name:    "timestamp too far in future",
			mutate:  func(r *Record) { r.TS = now.Add(MaxFutureSkew).Unix() + 1 },
			wantErr: "future",
		},
		{
			name:   "timestamp at future boundary",
			mutate: func(r *Record) { r.TS = now.Add(MaxFutureSkew).Unix() },
		},
		{
			name:    "timestamp older than raw retention",
			mutate:  func(r *Record) { r.TS = now.Add(-retention).Unix() - 1 },
			wantErr: "older than raw retention",
		},
		{
			name:   "timestamp at retention boundary",
			mutate: func(r *Record) { r.TS = now.Add(-retention).Unix() },
		},
		{
			name:    "empty source",
			mutate:  func(r *Record) { r.Source = "" },
			wantErr: "source is required",
		},
		{
			name:   "source at max length",
			mutate: func(r *Record) { r.Source = strings.Repeat("s", MaxSourceBytes) },
		},
		{
			name:    "source over max length",
			mutate:  func(r *Record) { r.Source = strings.Repeat("s", MaxSourceBytes+1) },
			wantErr: "source exceeds",
		},
		{
			name:   "query stripped before length check",
			mutate: func(r *Record) { r.Path = "/a?" + strings.Repeat("q", 600) },
			check: func(t *testing.T, r Record) {
				if r.Path != "/a" {
					t.Errorf("Path = %q, want /a", r.Path)
				}
			},
		},
		{
			name:   "empty path defaults to root",
			mutate: func(r *Record) { r.Path = "" },
			check: func(t *testing.T, r Record) {
				if r.Path != "/" {
					t.Errorf("Path = %q, want /", r.Path)
				}
			},
		},
		{
			name:   "path at max length",
			mutate: func(r *Record) { r.Path = "/" + strings.Repeat("p", MaxPathBytes-1) },
		},
		{
			name:    "path over max length",
			mutate:  func(r *Record) { r.Path = "/" + strings.Repeat("p", MaxPathBytes) },
			wantErr: "path exceeds",
		},
		{
			name:   "status lower bound",
			mutate: func(r *Record) { r.Status = 100 },
		},
		{
			name:   "status upper bound",
			mutate: func(r *Record) { r.Status = 599 },
		},
		{
			name:    "status below range",
			mutate:  func(r *Record) { r.Status = 99 },
			wantErr: "status",
		},
		{
			name:    "status above range",
			mutate:  func(r *Record) { r.Status = 600 },
			wantErr: "status",
		},
		{
			name:   "zero duration",
			mutate: func(r *Record) { r.DurationMS = 0 },
		},
		{
			name:    "negative duration",
			mutate:  func(r *Record) { r.DurationMS = -1 },
			wantErr: "duration_ms",
		},
		{
			name:   "absent ip allowed",
			mutate: func(r *Record) { r.IP = "" },
			check: func(t *testing.T, r Record) {
				if r.IP != "" {
					t.Errorf("IP = %q, want empty", r.IP)
				}
			},
		},
		{
			name:   "ipv6 canonicalized",
			mutate: func(r *Record) { r.IP = "2001:0db8:0000:0000:0000:0000:0000:0001" },
			check: func(t *testing.T, r Record) {
				if r.IP != "2001:db8::1" {
					t.Errorf("IP = %q, want 2001:db8::1", r.IP)
				}
			},
		},
		{
			name:    "unparsable ip rejected",
			mutate:  func(r *Record) { r.IP = "not-an-ip" },
			wantErr: "invalid ip",
		},
		{
			name:   "user agent at max length",
			mutate: func(r *Record) { r.UserAgent = strings.Repeat("u", MaxUserAgentBytes) },
			check: func(t *testing.T, r Record) {
				if len(r.UserAgent) != MaxUserAgentBytes {
					t.Errorf("UserAgent len = %d, want %d", len(r.UserAgent), MaxUserAgentBytes)
				}
			},
		},
		{
			name:   "user agent truncated",
			mutate: func(r *Record) { r.UserAgent = strings.Repeat("u", MaxUserAgentBytes+50) },
			check: func(t *testing.T, r Record) {
				if len(r.UserAgent) != MaxUserAgentBytes {
					t.Errorf("UserAgent len = %d, want %d", len(r.UserAgent), MaxUserAgentBytes)
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := base()
			tc.mutate(&r)
			err := r.Validate(now, retention)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if tc.check != nil {
					tc.check(t, r)
				}
				return
			}
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %q, want containing %q", err.Error(), tc.wantErr)
			}
		})
	}
}
