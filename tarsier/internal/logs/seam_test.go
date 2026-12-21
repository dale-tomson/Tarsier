package logs

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dale-tomson/Tarsier/internal/model"
)

func writeSeamDisk(t *testing.T, baseDir string, sourceID int64, date string, entries []model.LogEntry) {
	t.Helper()
	blocks := encodeTestBlocks(t, [][]model.LogEntry{entries})
	dir := filepath.Join(baseDir, strconv.FormatInt(sourceID, 10))
	if err := os.MkdirAll(dir, 0750); err != nil {
		t.Fatal(err)
	}
	minTS := entries[0].Timestamp.UnixNano()
	maxTS := minTS
	minLevel := entries[0].Level
	maxLevel := entries[0].Level
	var streamMask uint8
	for _, e := range entries {
		ts := e.Timestamp.UnixNano()
		if ts < minTS {
			minTS = ts
		}
		if ts > maxTS {
			maxTS = ts
		}
		if e.Level < minLevel {
			minLevel = e.Level
		}
		if e.Level > maxLevel {
			maxLevel = e.Level
		}
		streamMask |= 1 << uint8(e.Stream)
	}
	meta := BlockMeta{
		MinTS:         minTS,
		MaxTS:         maxTS,
		MinLevel:      minLevel,
		MaxLevel:      maxLevel,
		StreamMask:    streamMask,
		FileOffset:    0,
		CompressedLen: uint32(len(blocks[0])),
		RecordCount:   uint32(len(entries)),
	}
	var rec [IndexRecordSize]byte
	MarshalIndexRecord(&rec, meta)
	if err := os.WriteFile(filepath.Join(dir, date+".idx"), rec[:], 0640); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, date+".chunk"), blocks[0], 0640); err != nil {
		t.Fatal(err)
	}
}

func seamEntries(sourceID int64, ts time.Time, msg func(int) string) []model.LogEntry {
	entries := make([]model.LogEntry, 60)
	for i := range entries {
		entries[i] = model.LogEntry{
			Timestamp: ts,
			SourceID:  strconv.FormatInt(sourceID, 10),
			Level:     model.LevelInfo,
			Stream:    model.StreamStdout,
			Message:   []byte(msg(i + 1)),
		}
	}
	return entries
}

func TestLogQueryEngine_SeamSharedTimestamp_DistinctLines(t *testing.T) {
	tmpDir := t.TempDir()
	sourceID := int64(61)
	date := "2026-11-15"
	ts := time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC)

	entries := seamEntries(sourceID, ts, func(i int) string { return fmt.Sprintf("line %02d", i) })
	cache := NewTailCache(10, 50)
	for _, e := range entries {
		cache.Push(e)
	}
	writeSeamDisk(t, tmpDir, sourceID, date, entries)

	engine, err := NewLogQueryEngine(LogQueryEngineConfig{BaseDir: tmpDir, TailCache: cache})
	if err != nil {
		t.Fatal(err)
	}
	res, err := engine.Search(context.Background(), LogQuery{SourceID: sourceID, Limit: 100})
	if err != nil {
		t.Fatalf("search failed: %v", err)
	}
	if len(res.Entries) != 60 {
		t.Fatalf("got %d entries, want 60", len(res.Entries))
	}
	for i, entry := range res.Entries {
		want := fmt.Sprintf("line %02d", 60-i)
		if entry.Line != want {
			t.Fatalf("entry %d: got %q, want %q", i, entry.Line, want)
		}
	}
}

func TestLogQueryEngine_SeamSharedTimestamp_IdenticalLines(t *testing.T) {
	tmpDir := t.TempDir()
	sourceID := int64(62)
	date := "2026-11-15"
	ts := time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC)

	entries := seamEntries(sourceID, ts, func(int) string { return "same line" })
	cache := NewTailCache(10, 50)
	for _, e := range entries {
		cache.Push(e)
	}
	writeSeamDisk(t, tmpDir, sourceID, date, entries)

	engine, err := NewLogQueryEngine(LogQueryEngineConfig{BaseDir: tmpDir, TailCache: cache})
	if err != nil {
		t.Fatal(err)
	}
	res, err := engine.Search(context.Background(), LogQuery{SourceID: sourceID, Limit: 100})
	if err != nil {
		t.Fatalf("search failed: %v", err)
	}
	if len(res.Entries) != 60 {
		t.Fatalf("got %d entries, want 60", len(res.Entries))
	}
	for i, entry := range res.Entries {
		if entry.Line != "same line" {
			t.Fatalf("entry %d: got %q, want same line", i, entry.Line)
		}
	}
}

func TestLogQueryEngine_SeamSharedTimestamp_Pagination(t *testing.T) {
	tmpDir := t.TempDir()
	sourceID := int64(63)
	date := "2026-11-15"
	ts := time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC)

	entries := seamEntries(sourceID, ts, func(i int) string { return fmt.Sprintf("line %02d", i) })
	cache := NewTailCache(10, 50)
	for _, e := range entries {
		cache.Push(e)
	}
	writeSeamDisk(t, tmpDir, sourceID, date, entries)

	engine, err := NewLogQueryEngine(LogQueryEngineConfig{BaseDir: tmpDir, TailCache: cache})
	if err != nil {
		t.Fatal(err)
	}

	var collected []string
	cursor := ""
	page := 0
	for {
		page++
		res, err := engine.Search(context.Background(), LogQuery{
			SourceID: sourceID,
			Cursor:   cursor,
			Limit:    30,
		})
		if err != nil {
			t.Fatalf("page %d search failed: %v", page, err)
		}
		for _, entry := range res.Entries {
			collected = append(collected, entry.Line)
		}
		if page == 1 {
			if len(res.Entries) != 30 || !res.HasMore || res.NextCursor == "" {
				t.Fatalf("page 1 unexpected: entries=%d hasMore=%v cursor=%q", len(res.Entries), res.HasMore, res.NextCursor)
			}
		}
		if page == 2 {
			if len(res.Entries) != 30 {
				t.Fatalf("page 2: got %d entries, want 30", len(res.Entries))
			}
			if len(res.Entries) > 0 {
				if !strings.HasPrefix(res.Entries[0].ID, "mem:") {
					t.Fatalf("page 2 first entry should come from cache, got ID %q", res.Entries[0].ID)
				}
				if !strings.Contains(res.Entries[len(res.Entries)-1].ID, date+":") {
					t.Fatalf("page 2 last entry should come from disk, got ID %q", res.Entries[len(res.Entries)-1].ID)
				}
			}
		}
		if !res.HasMore {
			break
		}
		cursor = res.NextCursor
		if page > 5 {
			t.Fatalf("pagination did not terminate")
		}
	}

	if page != 2 {
		t.Fatalf("got %d pages, want 2", page)
	}
	if len(collected) != 60 {
		t.Fatalf("got %d entries total, want 60", len(collected))
	}
	seen := make(map[string]bool, 60)
	for i, line := range collected {
		want := fmt.Sprintf("line %02d", 60-i)
		if line != want {
			t.Fatalf("collected %d: got %q, want %q", i, line, want)
		}
		if seen[line] {
			t.Fatalf("duplicate line %q", line)
		}
		seen[line] = true
	}
}
