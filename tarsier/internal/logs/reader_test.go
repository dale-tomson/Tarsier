package logs

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dale-tomson/Tarsier/internal/model"
	"github.com/klauspost/compress/zstd"
)

func TestLogQueryEngine_HotCacheAndDiskSeamlessPagination(t *testing.T) {
	tmpDir := t.TempDir()
	sourceID := int64(10)

	tailCache := NewTailCache(10, 300)
	idxMgr := NewIndexManager(tmpDir)
	defer idxMgr.Close()

	chunkCfg := ChunkWriterConfig{
		BaseDir:          tmpDir,
		Now:              func() time.Time { return time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC) },
		BlockTargetBytes: 16 * 1024,
		FlushInterval:    1 * time.Second,
		ZstdLevel:        zstd.SpeedFastest,
		OnBlockFlushed: func(meta BlockMeta) {
			_ = idxMgr.AppendBlock(meta)
		},
	}

	chunkMgr, err := NewChunkWriterManager(chunkCfg)
	if err != nil {
		t.Fatalf("NewChunkWriterManager failed: %v", err)
	}

	baseTime := time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC)

	// Ingest 1000 lines into both TailCache and ChunkWriterManager
	for i := 1; i <= 1000; i++ {
		entry := model.LogEntry{
			Timestamp: baseTime.Add(time.Duration(i) * time.Millisecond),
			SourceID:  fmt.Sprintf("%d", sourceID),
			Level:     model.LevelInfo,
			Stream:    model.StreamStdout,
			Message:   []byte(fmt.Sprintf("log line %04d message payload", i)),
		}
		tailCache.Push(entry)
		if err := chunkMgr.Write(entry); err != nil {
			t.Fatalf("Write %d failed: %v", i, err)
		}
	}

	if err := chunkMgr.Close(context.Background()); err != nil {
		t.Fatalf("chunkMgr.Close failed: %v", err)
	}
	if err := idxMgr.Sync(); err != nil {
		t.Fatalf("idxMgr.Sync failed: %v", err)
	}

	engine, err := NewLogQueryEngine(LogQueryEngineConfig{
		BaseDir:   tmpDir,
		TailCache: tailCache,
	})
	if err != nil {
		t.Fatalf("NewLogQueryEngine failed: %v", err)
	}

	ctx := context.Background()

	// Page 1: Query "" Limit 200 (should serve from TailCache, lines 1000..801)
	res1, err := engine.Search(ctx, LogQuery{
		SourceID: sourceID,
		Limit:    200,
	})
	if err != nil {
		t.Fatalf("Page 1 failed: %v", err)
	}

	if !res1.FromCache {
		t.Errorf("Page 1: expected FromCache == true")
	}
	if res1.ScannedBlocks != 0 {
		t.Errorf("Page 1: expected ScannedBlocks == 0, got %d", res1.ScannedBlocks)
	}
	if len(res1.Entries) != 200 {
		t.Fatalf("Page 1: expected 200 entries, got %d", len(res1.Entries))
	}
	if !res1.HasMore {
		t.Errorf("Page 1: expected HasMore == true")
	}
	if res1.NextCursor == "" {
		t.Errorf("Page 1: expected NextCursor to be populated")
	}

	// Verify Page 1 order: 1000 down to 801
	for idx, entry := range res1.Entries {
		expectedNum := 1000 - idx
		expectedLine := fmt.Sprintf("log line %04d message payload", expectedNum)
		if entry.Line != expectedLine {
			t.Fatalf("Page 1 entry %d mismatch: exp %q, got %q", idx, expectedLine, entry.Line)
		}
	}

	// Page 2: Query using Page 1 NextCursor, Limit 200
	// 800..701 should come from TailCache (100 lines), 700..601 from disk (100 lines)
	res2, err := engine.Search(ctx, LogQuery{
		SourceID: sourceID,
		Cursor:   res1.NextCursor,
		Limit:    200,
	})
	if err != nil {
		t.Fatalf("Page 2 failed: %v", err)
	}

	if len(res2.Entries) != 200 {
		t.Fatalf("Page 2: expected 200 entries, got %d", len(res2.Entries))
	}

	// Verify Page 2 order: 800 down to 601 with zero duplicates or gaps
	for idx, entry := range res2.Entries {
		expectedNum := 800 - idx
		expectedLine := fmt.Sprintf("log line %04d message payload", expectedNum)
		if entry.Line != expectedLine {
			t.Fatalf("Page 2 entry %d mismatch: exp %q, got %q (ID: %s)", idx, expectedLine, entry.Line, entry.ID)
		}
	}
}

func TestLogQueryEngine_FilteredKeywordAndRegexSearch(t *testing.T) {
	tmpDir := t.TempDir()
	sourceID := int64(22)

	idxMgr := NewIndexManager(tmpDir)
	defer idxMgr.Close()

	chunkCfg := ChunkWriterConfig{
		BaseDir:          tmpDir,
		Now:              func() time.Time { return time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC) },
		BlockTargetBytes: 16 * 1024,
		FlushInterval:    1 * time.Second,
		ZstdLevel:        zstd.SpeedFastest,
		OnBlockFlushed: func(meta BlockMeta) {
			_ = idxMgr.AppendBlock(meta)
		},
	}

	chunkMgr, err := NewChunkWriterManager(chunkCfg)
	if err != nil {
		t.Fatalf("NewChunkWriterManager failed: %v", err)
	}

	baseTime := time.Date(2026, 11, 15, 10, 0, 0, 0, time.UTC)
	const totalLines = 10000

	r := rand.New(rand.NewSource(1337))
	needleIndices := make(map[int]bool)

	// Inject 5 needle lines at specific points
	needles := []int{1500, 3200, 5800, 7400, 9100}
	for _, n := range needles {
		needleIndices[n] = true
	}

	for i := 1; i <= totalLines; i++ {
		ts := baseTime.Add(time.Duration(i) * time.Millisecond)

		var lvl model.Level
		var stream model.Stream
		var msg string

		if needleIndices[i] {
			lvl = model.LevelError
			stream = model.StreamStderr
			msg = fmt.Sprintf("CRITICAL failure: timeout connecting to redis-%02d shard", i%10)
		} else {
			// Routine background logs: 95% Info, 5% Debug, all stdout
			lvl = model.LevelInfo
			if r.Float64() < 0.1 {
				lvl = model.LevelDebug
			}
			stream = model.StreamStdout
			msg = fmt.Sprintf("routine background operation %d completed successfully", i)
		}

		_ = chunkMgr.Write(model.LogEntry{
			Timestamp: ts,
			SourceID:  fmt.Sprintf("%d", sourceID),
			Level:     lvl,
			Stream:    stream,
			Message:   []byte(msg),
		})
	}

	_ = chunkMgr.Close(context.Background())
	_ = idxMgr.Sync()

	engine, err := NewLogQueryEngine(LogQueryEngineConfig{
		BaseDir: tmpDir,
	})
	if err != nil {
		t.Fatalf("NewLogQueryEngine failed: %v", err)
	}

	ctx := context.Background()

	// 1. Substring query with MinLevel: LevelError and Stream: StreamStderr
	subRes, err := engine.Search(ctx, LogQuery{
		SourceID:   sourceID,
		Query:      "REDIS-",
		IgnoreCase: true,
		MinLevel:   model.LevelError,
		Stream:     model.StreamStderr,
		Limit:      50,
	})
	if err != nil {
		t.Fatalf("Substring search failed: %v", err)
	}

	if len(subRes.Entries) != len(needles) {
		t.Fatalf("expected %d entries, got %d", len(needles), len(subRes.Entries))
	}

	// 2. Regex query: redis-\d+
	regRes, err := engine.Search(ctx, LogQuery{
		SourceID:   sourceID,
		Query:      `redis-\d+`,
		Regex:      true,
		IgnoreCase: true,
		MinLevel:   model.LevelError,
		Stream:     model.StreamStderr,
		Limit:      50,
	})
	if err != nil {
		t.Fatalf("Regex search failed: %v", err)
	}

	if len(regRes.Entries) != len(subRes.Entries) {
		t.Fatalf("regex entries count %d != substring entries count %d", len(regRes.Entries), len(subRes.Entries))
	}

	for i := range subRes.Entries {
		if subRes.Entries[i].Line != regRes.Entries[i].Line {
			t.Errorf("entry %d mismatch between substring and regex: %q vs %q", i, subRes.Entries[i].Line, regRes.Entries[i].Line)
		}
	}
}

func TestLogQueryEngine_ReadContextAcrossBlockBoundary(t *testing.T) {
	tmpDir := t.TempDir()
	sourceID := int64(33)
	dateStr := "2026-11-15"

	idxMgr := NewIndexManager(tmpDir)
	defer idxMgr.Close()

	// Small block target to force multiple blocks
	chunkCfg := ChunkWriterConfig{
		BaseDir:          tmpDir,
		Now:              func() time.Time { return time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC) },
		BlockTargetBytes: 1024,
		FlushInterval:    1 * time.Second,
		ZstdLevel:        zstd.SpeedFastest,
		OnBlockFlushed: func(meta BlockMeta) {
			_ = idxMgr.AppendBlock(meta)
		},
	}

	chunkMgr, err := NewChunkWriterManager(chunkCfg)
	if err != nil {
		t.Fatalf("NewChunkWriterManager failed: %v", err)
	}

	baseTime := time.Date(2026, 11, 15, 14, 0, 0, 0, time.UTC)
	const totalLines = 500

	for i := 1; i <= totalLines; i++ {
		_ = chunkMgr.Write(model.LogEntry{
			Timestamp: baseTime.Add(time.Duration(i) * time.Millisecond),
			SourceID:  fmt.Sprintf("%d", sourceID),
			Level:     model.LevelInfo,
			Message:   []byte(fmt.Sprintf("context line %04d payload", i)),
		})
	}

	_ = chunkMgr.Close(context.Background())
	_ = idxMgr.Sync()

	engine, err := NewLogQueryEngine(LogQueryEngineConfig{
		BaseDir: tmpDir,
	})
	if err != nil {
		t.Fatalf("NewLogQueryEngine failed: %v", err)
	}

	// Read blocks in .idx to find block #2
	idxPath := filepath.Join(tmpDir, "33", dateStr+".idx")
	idxData, err := os.ReadFile(idxPath)
	if err != nil {
		t.Fatalf("read idx failed: %v", err)
	}

	numBlocks := len(idxData) / IndexRecordSize
	if numBlocks < 3 {
		t.Fatalf("expected at least 3 blocks, got %d", numBlocks)
	}

	// Inspect block 1 (second block)
	metaBlock1, err := UnmarshalIndexRecord(idxData[IndexRecordSize : 2*IndexRecordSize])
	if err != nil {
		t.Fatalf("unmarshal block 1 failed: %v", err)
	}

	// Target record is at index 2 of block #2
	targetRecordID := fmt.Sprintf("%s:%d:2", dateStr, metaBlock1.FileOffset)

	records, targetIdx, err := engine.ReadContext(context.Background(), sourceID, targetRecordID, 5, 5)
	if err != nil {
		t.Fatalf("ReadContext failed: %v", err)
	}

	// 5 before + 1 target + 5 after = 11 records
	if len(records) != 11 {
		t.Fatalf("expected 11 records, got %d", len(records))
	}

	if targetIdx != 5 {
		t.Errorf("expected targetIdx == 5, got %d", targetIdx)
	}

	if records[targetIdx].ID != targetRecordID {
		t.Errorf("expected target record ID %s, got %s", targetRecordID, records[targetIdx].ID)
	}

	// Verify records are in strict chronological order
	for i := 1; i < len(records); i++ {
		if records[i].TS <= records[i-1].TS {
			t.Errorf("records not in strictly increasing order at index %d: %d <= %d", i, records[i].TS, records[i-1].TS)
		}
	}
}

func TestDecodeCursor_Validation(t *testing.T) {
	encodeRaw := func(raw string) string {
		return base64.RawURLEncoding.EncodeToString([]byte(raw))
	}

	tests := []struct {
		name    string
		cursor  string
		wantTS  int64
		wantTie uint64
		wantMem bool
		wantErr bool
	}{
		{
			name:    "valid disk cursor",
			cursor:  EncodeCursor(1700000000123456789, 42, false),
			wantTS:  1700000000123456789,
			wantTie: 42,
			wantMem: false,
		},
		{
			name:    "valid memory cursor",
			cursor:  EncodeCursor(1700000000987654321, 99, true),
			wantTS:  1700000000987654321,
			wantTie: 99,
			wantMem: true,
		},
		{
			name:   "empty cursor",
			cursor: "",
		},
		{
			name:    "bad base64",
			cursor:  "!!!not-valid-base64!!!",
			wantErr: true,
		},
		{
			name:    "padded base64 rejected",
			cursor:  base64.URLEncoding.EncodeToString([]byte("d:100:1")),
			wantErr: true,
		},
		{
			name:    "too few segments",
			cursor:  encodeRaw("d:1700000000"),
			wantErr: true,
		},
		{
			name:    "too many segments",
			cursor:  encodeRaw("d:1700000000:42:extra"),
			wantErr: true,
		},
		{
			name:    "single segment",
			cursor:  encodeRaw("d"),
			wantErr: true,
		},
		{
			name:    "unknown tag",
			cursor:  encodeRaw("x:1700000000:42"),
			wantErr: true,
		},
		{
			name:    "empty tag",
			cursor:  encodeRaw(":1700000000:42"),
			wantErr: true,
		},
		{
			name:    "v1 prefix tag rejected",
			cursor:  encodeRaw("v1:1700000000:42"),
			wantErr: true,
		},
		{
			name:    "non-numeric timestamp",
			cursor:  encodeRaw("d:abc:42"),
			wantErr: true,
		},
		{
			name:    "non-numeric tie",
			cursor:  encodeRaw("m:1700000000:xyz"),
			wantErr: true,
		},
		{
			name:    "negative tie",
			cursor:  encodeRaw("d:1700000000:-1"),
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ts, tie, isMem, err := DecodeCursor(tc.cursor)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error for cursor %q, got nil", tc.cursor)
				}
				if !errors.Is(err, ErrInvalidQuery) {
					t.Fatalf("expected error wrapping ErrInvalidQuery, got %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if ts != tc.wantTS || tie != tc.wantTie || isMem != tc.wantMem {
				t.Fatalf("got (%d, %d, %v), want (%d, %d, %v)", ts, tie, isMem, tc.wantTS, tc.wantTie, tc.wantMem)
			}
		})
	}
}

func TestLogQueryEngine_Search_InvalidCursor(t *testing.T) {
	tmpDir := t.TempDir()
	tailCache := NewTailCache(10, 100)
	tailCache.Push(model.LogEntry{
		Timestamp: time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC),
		SourceID:  "1",
		Level:     model.LevelInfo,
		Stream:    model.StreamStdout,
		Message:   []byte("sample line"),
	})

	engine, err := NewLogQueryEngine(LogQueryEngineConfig{
		BaseDir:   tmpDir,
		TailCache: tailCache,
	})
	if err != nil {
		t.Fatalf("NewLogQueryEngine failed: %v", err)
	}

	tests := []struct {
		name   string
		cursor string
	}{
		{
			name:   "bad base64",
			cursor: "!!!bad!!!",
		},
		{
			name:   "wrong segment count",
			cursor: base64.RawURLEncoding.EncodeToString([]byte("d:12345")),
		},
		{
			name:   "unknown tag",
			cursor: base64.RawURLEncoding.EncodeToString([]byte("z:12345:1")),
		},
		{
			name:   "non-numeric timestamp",
			cursor: base64.RawURLEncoding.EncodeToString([]byte("d:not-a-ts:1")),
		},
		{
			name:   "non-numeric tie",
			cursor: base64.RawURLEncoding.EncodeToString([]byte("m:12345:not-a-tie")),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := engine.Search(context.Background(), LogQuery{
				SourceID: 1,
				Cursor:   tc.cursor,
				Limit:    10,
			})
			if err == nil {
				t.Fatalf("expected error for invalid cursor %q, got nil", tc.cursor)
			}
			if !errors.Is(err, ErrInvalidQuery) {
				t.Fatalf("expected error wrapping ErrInvalidQuery, got %v", err)
			}
		})
	}
}

func TestLogQueryEngine_EmptyTailCacheFallsBackToDisk(t *testing.T) {
	tmpDir := t.TempDir()
	sourceID := int64(42)

	tailCache := NewTailCache(10, 100) // empty for sourceID (ring == nil)
	idxMgr := NewIndexManager(tmpDir)
	defer idxMgr.Close()

	chunkCfg := ChunkWriterConfig{
		BaseDir:          tmpDir,
		Now:              func() time.Time { return time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC) },
		BlockTargetBytes: 1024,
		FlushInterval:    1 * time.Second,
		ZstdLevel:        zstd.SpeedFastest,
		OnBlockFlushed: func(meta BlockMeta) {
			_ = idxMgr.AppendBlock(meta)
		},
	}

	chunkMgr, err := NewChunkWriterManager(chunkCfg)
	if err != nil {
		t.Fatalf("NewChunkWriterManager failed: %v", err)
	}

	baseTime := time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC)
	const totalDiskLines = 50
	for i := 1; i <= totalDiskLines; i++ {
		if err := chunkMgr.Write(model.LogEntry{
			Timestamp: baseTime.Add(time.Duration(i) * time.Millisecond),
			SourceID:  fmt.Sprintf("%d", sourceID),
			Level:     model.LevelInfo,
			Stream:    model.StreamStdout,
			Message:   []byte(fmt.Sprintf("disk line %04d", i)),
		}); err != nil {
			t.Fatalf("Write %d failed: %v", i, err)
		}
	}

	if err := chunkMgr.Close(context.Background()); err != nil {
		t.Fatalf("chunkMgr.Close failed: %v", err)
	}
	if err := idxMgr.Sync(); err != nil {
		t.Fatalf("idxMgr.Sync failed: %v", err)
	}

	engine, err := NewLogQueryEngine(LogQueryEngineConfig{
		BaseDir:   tmpDir,
		TailCache: tailCache,
	})
	if err != nil {
		t.Fatalf("NewLogQueryEngine failed: %v", err)
	}

	const limit = 20
	res, err := engine.Search(context.Background(), LogQuery{
		SourceID: sourceID,
		Limit:    limit,
	})
	if err != nil {
		t.Fatalf("Search failed: %v", err)
	}

	if res.FromCache {
		t.Errorf("expected FromCache == false, got true")
	}
	if res.ScannedBlocks <= 0 {
		t.Errorf("expected ScannedBlocks > 0, got %d", res.ScannedBlocks)
	}
	if len(res.Entries) != limit {
		t.Fatalf("expected %d entries, got %d", limit, len(res.Entries))
	}
	if !res.HasMore {
		t.Errorf("expected HasMore == true")
	}
	if res.NextCursor == "" {
		t.Errorf("expected NextCursor to be populated")
	}

	for idx, entry := range res.Entries {
		expectedNum := totalDiskLines - idx
		expectedLine := fmt.Sprintf("disk line %04d", expectedNum)
		if entry.Line != expectedLine {
			t.Fatalf("entry %d mismatch: exp %q, got %q", idx, expectedLine, entry.Line)
		}
	}
}

func TestLogQueryEngine_PartialTailCacheMergesWithDisk(t *testing.T) {
	tmpDir := t.TempDir()
	sourceID := int64(43)

	// Capacity 100, while we only push 5 lines into RAM (< capacity and < limit)
	tailCache := NewTailCache(10, 100)
	idxMgr := NewIndexManager(tmpDir)
	defer idxMgr.Close()

	chunkCfg := ChunkWriterConfig{
		BaseDir:          tmpDir,
		Now:              func() time.Time { return time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC) },
		BlockTargetBytes: 1024,
		FlushInterval:    1 * time.Second,
		ZstdLevel:        zstd.SpeedFastest,
		OnBlockFlushed: func(meta BlockMeta) {
			_ = idxMgr.AppendBlock(meta)
		},
	}

	chunkMgr, err := NewChunkWriterManager(chunkCfg)
	if err != nil {
		t.Fatalf("NewChunkWriterManager failed: %v", err)
	}

	baseTime := time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC)
	const diskLines = 40
	const ramLines = 5

	// Older lines 1..40 reside on disk only
	for i := 1; i <= diskLines; i++ {
		if err := chunkMgr.Write(model.LogEntry{
			Timestamp: baseTime.Add(time.Duration(i) * time.Millisecond),
			SourceID:  fmt.Sprintf("%d", sourceID),
			Level:     model.LevelInfo,
			Stream:    model.StreamStdout,
			Message:   []byte(fmt.Sprintf("merged line %04d", i)),
		}); err != nil {
			t.Fatalf("Write %d failed: %v", i, err)
		}
	}

	if err := chunkMgr.Close(context.Background()); err != nil {
		t.Fatalf("chunkMgr.Close failed: %v", err)
	}
	if err := idxMgr.Sync(); err != nil {
		t.Fatalf("idxMgr.Sync failed: %v", err)
	}

	// Newer lines 41..45 reside in TailCache only
	for i := diskLines + 1; i <= diskLines+ramLines; i++ {
		tailCache.Push(model.LogEntry{
			Timestamp: baseTime.Add(time.Duration(i) * time.Millisecond),
			SourceID:  fmt.Sprintf("%d", sourceID),
			Level:     model.LevelInfo,
			Stream:    model.StreamStdout,
			Message:   []byte(fmt.Sprintf("merged line %04d", i)),
		})
	}

	engine, err := NewLogQueryEngine(LogQueryEngineConfig{
		BaseDir:   tmpDir,
		TailCache: tailCache,
	})
	if err != nil {
		t.Fatalf("NewLogQueryEngine failed: %v", err)
	}

	const limit = 20
	res, err := engine.Search(context.Background(), LogQuery{
		SourceID: sourceID,
		Limit:    limit,
	})
	if err != nil {
		t.Fatalf("Search failed: %v", err)
	}

	if res.FromCache {
		t.Errorf("expected FromCache == false when disk blocks were scanned, got true")
	}
	if res.ScannedBlocks <= 0 {
		t.Errorf("expected ScannedBlocks > 0, got %d", res.ScannedBlocks)
	}
	if len(res.Entries) != limit {
		t.Fatalf("expected %d entries, got %d", limit, len(res.Entries))
	}
	if !res.HasMore {
		t.Errorf("expected HasMore == true")
	}
	if res.NextCursor == "" {
		t.Errorf("expected NextCursor to be populated")
	}

	// Verify seamless newest-first merge: 45..41 (TailCache) followed by 40..26 (disk)
	total := diskLines + ramLines
	for idx, entry := range res.Entries {
		expectedNum := total - idx
		expectedLine := fmt.Sprintf("merged line %04d", expectedNum)
		if entry.Line != expectedLine {
			t.Fatalf("entry %d mismatch: exp %q, got %q (ID: %s)", idx, expectedLine, entry.Line, entry.ID)
		}
	}

	// Pure-cache source with < limit entries and no disk chunks still reports FromCache == true
	pureCacheSourceID := int64(44)
	for i := 1; i <= ramLines; i++ {
		tailCache.Push(model.LogEntry{
			Timestamp: baseTime.Add(time.Duration(i) * time.Millisecond),
			SourceID:  fmt.Sprintf("%d", pureCacheSourceID),
			Level:     model.LevelInfo,
			Stream:    model.StreamStdout,
			Message:   []byte(fmt.Sprintf("pure cache line %04d", i)),
		})
	}

	pureRes, err := engine.Search(context.Background(), LogQuery{
		SourceID: pureCacheSourceID,
		Limit:    limit,
	})
	if err != nil {
		t.Fatalf("pure-cache Search failed: %v", err)
	}
	if !pureRes.FromCache {
		t.Errorf("expected FromCache == true for pure-cache response, got false")
	}
	if pureRes.ScannedBlocks != 0 {
		t.Errorf("expected ScannedBlocks == 0 for pure-cache response, got %d", pureRes.ScannedBlocks)
	}
	if len(pureRes.Entries) != ramLines {
		t.Fatalf("expected %d entries, got %d", ramLines, len(pureRes.Entries))
	}
	if pureRes.HasMore {
		t.Errorf("expected HasMore == false for pure-cache response")
	}
}

func BenchmarkLogQueryEngine_1HourSingleSourceScan(b *testing.B) {
	tmpDir := b.TempDir()
	sourceID := int64(88)

	idxMgr := NewIndexManager(tmpDir)
	defer idxMgr.Close()

	chunkCfg := ChunkWriterConfig{
		BaseDir:          tmpDir,
		Now:              func() time.Time { return time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC) },
		BlockTargetBytes: 65536,
		FlushInterval:    1 * time.Second,
		ZstdLevel:        zstd.SpeedDefault,
		OnBlockFlushed: func(meta BlockMeta) {
			_ = idxMgr.AppendBlock(meta)
		},
	}

	chunkMgr, err := NewChunkWriterManager(chunkCfg)
	if err != nil {
		b.Fatalf("NewChunkWriterManager failed: %v", err)
	}

	baseTime := time.Date(2026, 11, 15, 10, 0, 0, 0, time.UTC)
	const totalLines = 50000

	for i := 1; i <= totalLines; i++ {
		ts := baseTime.Add(time.Duration(i*70) * time.Millisecond) // ~3500s ~ 1 hour

		lvl := model.LevelInfo
		msg := fmt.Sprintf(`{"ts":"%s","service":"billing","op":"compute_tax","cust_id":%d,"amount":45.20}`,
			ts.Format(time.RFC3339Nano), i)

		// Inject 3 deadlock errors
		if i == 12000 || i == 28000 || i == 45000 {
			lvl = model.LevelError
			msg = `{"level":"error","error":"transaction deadlock detected on account lock"}`
		}

		_ = chunkMgr.Write(model.LogEntry{
			Timestamp: ts,
			SourceID:  fmt.Sprintf("%d", sourceID),
			Level:     lvl,
			Stream:    model.StreamStdout,
			Message:   []byte(msg),
		})
	}

	_ = chunkMgr.Close(context.Background())
	_ = idxMgr.Sync()

	engine, err := NewLogQueryEngine(LogQueryEngineConfig{
		BaseDir: tmpDir,
	})
	if err != nil {
		b.Fatalf("NewLogQueryEngine failed: %v", err)
	}

	ctx := context.Background()
	query := LogQuery{
		SourceID:   sourceID,
		Query:      "deadlock detected",
		MinLevel:   model.LevelError,
		IgnoreCase: true,
		Limit:      50,
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := engine.Search(ctx, query)
		if err != nil {
			b.Fatal(err)
		}
		if len(res.Entries) != 3 {
			b.Fatalf("expected 3 entries, got %d", len(res.Entries))
		}
	}
}

func TestReadContext_RejectsPathTraversal(t *testing.T) {
	baseDir := t.TempDir()
	// Create an .idx file outside the source directory to prove traversal is blocked.
	if err := os.MkdirAll(filepath.Join(baseDir, "1"), 0755); err != nil {
		t.Fatalf("mkdir source dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(baseDir, "2026-11-15.idx"), []byte("secret"), 0644); err != nil {
		t.Fatalf("write outside idx: %v", err)
	}

	engine, err := NewLogQueryEngine(LogQueryEngineConfig{BaseDir: baseDir})
	if err != nil {
		t.Fatalf("NewLogQueryEngine failed: %v", err)
	}

	ids := []string{
		"../2026-11-15:0:0",
		"../../etc/passwd:0:0",
		"2026/11/15:0:0",
		"2026-11-15/../evil:0:0",
		"not-a-date:0:0",
		"2026-11-15:-1:0",
		"2026-11-15:0:-1",
	}
	for _, id := range ids {
		t.Run(id, func(t *testing.T) {
			_, _, err := engine.ReadContext(context.Background(), 1, id, 1, 1)
			if !errors.Is(err, ErrRecordNotFound) {
				t.Fatalf("ReadContext(%q) error = %v, want ErrRecordNotFound", id, err)
			}
		})
	}
}

func TestDecodeCursor_PositionalValidation(t *testing.T) {
	encodeRaw := func(raw string) string {
		return base64.RawURLEncoding.EncodeToString([]byte(raw))
	}

	valid := EncodeDiskCursor("2026-11-15", 4096, 7)
	pc, err := decodeCursor(valid)
	if err != nil {
		t.Fatalf("decodeCursor(%q) failed: %v", valid, err)
	}
	if !pc.positional || pc.date != "2026-11-15" || pc.offset != 4096 || pc.recIdx != 7 {
		t.Fatalf("unexpected positional cursor: %+v", pc)
	}

	tests := []struct {
		name   string
		cursor string
	}{
		{name: "invalid date", cursor: encodeRaw("p:../evil:0:0")},
		{name: "short date", cursor: encodeRaw("p:2026-1-1:0:0")},
		{name: "non-numeric offset", cursor: encodeRaw("p:2026-11-15:abc:0")},
		{name: "negative offset", cursor: encodeRaw("p:2026-11-15:-1:0")},
		{name: "non-numeric recIdx", cursor: encodeRaw("p:2026-11-15:0:abc")},
		{name: "negative recIdx", cursor: encodeRaw("p:2026-11-15:0:-1")},
		{name: "too many segments", cursor: encodeRaw("p:2026-11-15:0:0:extra")},
		{name: "padded base64", cursor: base64.URLEncoding.EncodeToString([]byte("p:2026-11-15:0:0"))},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := decodeCursor(tc.cursor); !errors.Is(err, ErrInvalidQuery) {
				t.Fatalf("decodeCursor(%q) error = %v, want ErrInvalidQuery", tc.cursor, err)
			}
		})
	}

	ts, tie, isMem, err := DecodeCursor(EncodeCursor(1700000000123456789, 42, false))
	if err != nil || ts != 1700000000123456789 || tie != 42 || isMem {
		t.Fatalf("legacy disk cursor regression: ts=%d tie=%d isMem=%v err=%v", ts, tie, isMem, err)
	}
}

func TestLogQueryEngine_Search_PositionalPagination(t *testing.T) {
	tmpDir := t.TempDir()
	sourceID := int64(21)
	date := "2026-11-15"
	base := time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC)

	mk := func(block, rec int, ts time.Time) model.LogEntry {
		return model.LogEntry{
			Timestamp: ts,
			SourceID:  fmt.Sprintf("%d", sourceID),
			Level:     model.LevelInfo,
			Stream:    model.StreamStdout,
			Message:   []byte(fmt.Sprintf("block-%d-rec-%d", block, rec)),
		}
	}
	blocks := encodeTestBlocks(t, [][]model.LogEntry{
		{
			mk(0, 0, base.Add(50*time.Second)),
			mk(0, 1, base.Add(10*time.Second)),
			mk(0, 2, base.Add(40*time.Second)),
		},
		{
			mk(1, 0, base.Add(20*time.Second)),
			mk(1, 1, base.Add(30*time.Second)),
			mk(1, 2, base.Add(5*time.Second)),
		},
	})

	dir := filepath.Join(tmpDir, "21")
	if err := os.MkdirAll(dir, 0750); err != nil {
		t.Fatal(err)
	}
	var idxBytes []byte
	var chunkBytes []byte
	for i, blk := range blocks {
		meta := BlockMeta{
			MinTS:         base.Add(5 * time.Second).UnixNano(),
			MaxTS:         base.Add(50 * time.Second).UnixNano(),
			MinLevel:      model.LevelInfo,
			MaxLevel:      model.LevelInfo,
			StreamMask:    1 << uint8(model.StreamStdout),
			FileOffset:    int64(len(chunkBytes)),
			CompressedLen: uint32(len(blk)),
			RecordCount:   3,
		}
		var rec [IndexRecordSize]byte
		MarshalIndexRecord(&rec, meta)
		idxBytes = append(idxBytes, rec[:]...)
		chunkBytes = append(chunkBytes, blk...)
		_ = i
	}
	if err := os.WriteFile(filepath.Join(dir, date+".idx"), idxBytes, 0640); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, date+".chunk"), chunkBytes, 0640); err != nil {
		t.Fatal(err)
	}

	engine, err := NewLogQueryEngine(LogQueryEngineConfig{BaseDir: tmpDir})
	if err != nil {
		t.Fatal(err)
	}

	expected := []string{
		"block-1-rec-2", "block-1-rec-1", "block-1-rec-0",
		"block-0-rec-2", "block-0-rec-1", "block-0-rec-0",
	}
	var got []string
	cursor := ""
	for page := 0; page < 3; page++ {
		res, err := engine.Search(context.Background(), LogQuery{
			SourceID: sourceID,
			Cursor:   cursor,
			Limit:    2,
		})
		if err != nil {
			t.Fatalf("page %d search failed: %v", page+1, err)
		}
		if len(res.Entries) != 2 {
			t.Fatalf("page %d: got %d entries, want 2", page+1, len(res.Entries))
		}
		for _, entry := range res.Entries {
			got = append(got, entry.Line)
		}
		if page < 2 {
			if !res.HasMore || res.NextCursor == "" {
				t.Fatalf("page %d: expected HasMore and NextCursor", page+1)
			}
			pc, err := decodeCursor(res.NextCursor)
			if err != nil || !pc.positional {
				t.Fatalf("page %d: expected positional cursor, got %+v err=%v", page+1, pc, err)
			}
			cursor = res.NextCursor
		} else if res.HasMore {
			t.Fatalf("final page: expected HasMore=false")
		}
	}
	if len(got) != len(expected) {
		t.Fatalf("got %d records, want %d: %v", len(got), len(expected), got)
	}
	for i := range expected {
		if got[i] != expected[i] {
			t.Fatalf("record %d: got %q, want %q", i, got[i], expected[i])
		}
	}
}

func TestLogQueryEngine_Search_PositionalCursorSkipsSameTimestampDuplicates(t *testing.T) {
	tmpDir := t.TempDir()
	sourceID := int64(22)
	date := "2026-11-15"
	base := time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC)

	entries := make([]model.LogEntry, 5)
	for i := range entries {
		entries[i] = model.LogEntry{
			Timestamp: base,
			SourceID:  fmt.Sprintf("%d", sourceID),
			Level:     model.LevelInfo,
			Stream:    model.StreamStdout,
			Message:   []byte(fmt.Sprintf("same-ts-%d", i)),
		}
	}
	blocks := encodeTestBlocks(t, [][]model.LogEntry{entries})
	dir := filepath.Join(tmpDir, "22")
	if err := os.MkdirAll(dir, 0750); err != nil {
		t.Fatal(err)
	}
	meta := BlockMeta{
		MinTS:         base.UnixNano(),
		MaxTS:         base.UnixNano(),
		MinLevel:      model.LevelInfo,
		MaxLevel:      model.LevelInfo,
		StreamMask:    1 << uint8(model.StreamStdout),
		CompressedLen: uint32(len(blocks[0])),
		RecordCount:   5,
	}
	var rec [IndexRecordSize]byte
	MarshalIndexRecord(&rec, meta)
	if err := os.WriteFile(filepath.Join(dir, date+".idx"), rec[:], 0640); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, date+".chunk"), blocks[0], 0640); err != nil {
		t.Fatal(err)
	}

	engine, err := NewLogQueryEngine(LogQueryEngineConfig{BaseDir: tmpDir})
	if err != nil {
		t.Fatal(err)
	}

	var got []string
	cursor := ""
	for {
		res, err := engine.Search(context.Background(), LogQuery{
			SourceID: sourceID,
			Cursor:   cursor,
			Limit:    2,
		})
		if err != nil {
			t.Fatalf("search failed: %v", err)
		}
		for _, e := range res.Entries {
			got = append(got, e.Line)
		}
		if !res.HasMore {
			break
		}
		cursor = res.NextCursor
	}
	want := []string{"same-ts-4", "same-ts-3", "same-ts-2", "same-ts-1", "same-ts-0"}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("record %d: got %q, want %q", i, got[i], want[i])
		}
	}
}

func TestLogQueryEngine_Search_ZeroTimestampMemCursorUsesSequence(t *testing.T) {
	cache := NewTailCache(10, 100)
	base := time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC)
	for i := 1; i <= 10; i++ {
		cache.Push(model.LogEntry{
			Timestamp: base.Add(time.Duration(i) * time.Second),
			SourceID:  "1",
			Level:     model.LevelInfo,
			Stream:    model.StreamStdout,
			Message:   []byte(fmt.Sprintf("line %d", i)),
		})
	}

	engine, err := NewLogQueryEngine(LogQueryEngineConfig{
		BaseDir:   t.TempDir(),
		TailCache: cache,
	})
	if err != nil {
		t.Fatal(err)
	}

	res, err := engine.Search(context.Background(), LogQuery{
		SourceID: 1,
		Cursor:   EncodeCursor(0, 5, true),
		Limit:    10,
	})
	if err != nil {
		t.Fatalf("search failed: %v", err)
	}
	want := []string{"line 4", "line 3", "line 2", "line 1"}
	if len(res.Entries) != len(want) {
		t.Fatalf("got %d entries, want %d: %+v", len(res.Entries), len(want), res.Entries)
	}
	for i := range want {
		if res.Entries[i].Line != want[i] {
			t.Fatalf("entry %d: got %q, want %q", i, res.Entries[i].Line, want[i])
		}
	}

	direct := cache.QueryTail(TailQuery{
		SourceID:  1,
		HasBefore: true,
		BeforeSeq: 5,
		Limit:     10,
	})
	if len(direct.Entries) != len(want) {
		t.Fatalf("direct query got %d entries, want %d", len(direct.Entries), len(want))
	}
}

func TestLogQueryEngine_Search_ZeroCursorDoesNotRepeatFirstPage(t *testing.T) {
	tmpDir := t.TempDir()
	sourceID := int64(31)
	date := "2026-11-15"
	base := time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC)

	cache := NewTailCache(10, 100)
	entry := model.LogEntry{
		Timestamp: base,
		SourceID:  fmt.Sprintf("%d", sourceID),
		Level:     model.LevelInfo,
		Stream:    model.StreamStdout,
		Message:   []byte("cached line"),
	}
	cache.Push(entry)

	blocks := encodeTestBlocks(t, [][]model.LogEntry{{
		{
			Timestamp: base,
			SourceID:  fmt.Sprintf("%d", sourceID),
			Level:     model.LevelInfo,
			Stream:    model.StreamStdout,
			Message:   []byte("disk line"),
		},
	}})
	dir := filepath.Join(tmpDir, "31")
	if err := os.MkdirAll(dir, 0750); err != nil {
		t.Fatal(err)
	}
	meta := BlockMeta{
		MinTS:         base.UnixNano(),
		MaxTS:         base.UnixNano(),
		MinLevel:      model.LevelInfo,
		MaxLevel:      model.LevelInfo,
		StreamMask:    1 << uint8(model.StreamStdout),
		CompressedLen: uint32(len(blocks[0])),
		RecordCount:   1,
	}
	var rec [IndexRecordSize]byte
	MarshalIndexRecord(&rec, meta)
	if err := os.WriteFile(filepath.Join(dir, date+".idx"), rec[:], 0640); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, date+".chunk"), blocks[0], 0640); err != nil {
		t.Fatal(err)
	}

	engine, err := NewLogQueryEngine(LogQueryEngineConfig{
		BaseDir:   tmpDir,
		TailCache: cache,
	})
	if err != nil {
		t.Fatal(err)
	}

	page1, err := engine.Search(context.Background(), LogQuery{SourceID: sourceID, Limit: 10})
	if err != nil {
		t.Fatalf("page1 failed: %v", err)
	}
	if len(page1.Entries) == 0 {
		t.Fatal("expected page1 to return entries")
	}

	legacyDiskZero := base64.RawURLEncoding.EncodeToString([]byte("d:0:0"))
	for _, tc := range []struct {
		name   string
		cursor string
	}{
		{name: "mem zero cursor", cursor: EncodeCursor(0, 0, true)},
		{name: "legacy disk zero cursor", cursor: legacyDiskZero},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res, err := engine.Search(context.Background(), LogQuery{
				SourceID: sourceID,
				Cursor:   tc.cursor,
				Limit:    10,
			})
			if err != nil {
				t.Fatalf("search failed: %v", err)
			}
			if len(res.Entries) != 0 {
				t.Fatalf("expected no entries, got %+v", res.Entries)
			}
		})
	}

	direct := cache.QueryTail(TailQuery{
		SourceID:  sourceID,
		HasBefore: true,
		Limit:     10,
	})
	if len(direct.Entries) != 0 || direct.HasMoreOlder {
		t.Fatalf("zero memory cursor direct query: entries=%+v hasMoreOlder=%v", direct.Entries, direct.HasMoreOlder)
	}
}

func TestLogQueryEngine_Search_PositionalZeroCursorSkipsRecord(t *testing.T) {
	tmpDir := t.TempDir()
	sourceID := int64(32)
	date := "1970-01-01"
	base := time.Unix(0, 0).UTC()

	blocks := encodeTestBlocks(t, [][]model.LogEntry{{
		{
			Timestamp: base,
			SourceID:  fmt.Sprintf("%d", sourceID),
			Level:     model.LevelInfo,
			Stream:    model.StreamStdout,
			Message:   []byte("epoch record"),
		},
	}})
	dir := filepath.Join(tmpDir, "32")
	if err := os.MkdirAll(dir, 0750); err != nil {
		t.Fatal(err)
	}
	meta := BlockMeta{
		MinTS:         base.UnixNano(),
		MaxTS:         base.UnixNano(),
		MinLevel:      model.LevelInfo,
		MaxLevel:      model.LevelInfo,
		StreamMask:    1 << uint8(model.StreamStdout),
		CompressedLen: uint32(len(blocks[0])),
		RecordCount:   1,
	}
	var rec [IndexRecordSize]byte
	MarshalIndexRecord(&rec, meta)
	if err := os.WriteFile(filepath.Join(dir, date+".idx"), rec[:], 0640); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, date+".chunk"), blocks[0], 0640); err != nil {
		t.Fatal(err)
	}

	engine, err := NewLogQueryEngine(LogQueryEngineConfig{BaseDir: tmpDir})
	if err != nil {
		t.Fatal(err)
	}

	res, err := engine.Search(context.Background(), LogQuery{
		SourceID: sourceID,
		Cursor:   EncodeDiskCursor(date, 0, 0),
		Limit:    10,
	})
	if err != nil {
		t.Fatalf("search failed: %v", err)
	}
	if len(res.Entries) != 0 {
		t.Fatalf("expected record at cursor position to be skipped, got %+v", res.Entries)
	}
}

func TestLogQueryEngine_ReadContextLoadsMultipleBlocks(t *testing.T) {
	tmpDir := t.TempDir()
	sourceID := int64(44)
	date := "2026-11-15"
	base := time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC)

	blocksEntries := make([][]model.LogEntry, 5)
	for b := range blocksEntries {
		for r := 0; r < 3; r++ {
			global := b*3 + r
			blocksEntries[b] = append(blocksEntries[b], model.LogEntry{
				Timestamp: base.Add(time.Duration(global) * time.Second),
				SourceID:  fmt.Sprintf("%d", sourceID),
				Level:     model.LevelInfo,
				Stream:    model.StreamStdout,
				Message:   []byte(fmt.Sprintf("block-%d-rec-%d", b, r)),
			})
		}
	}
	encoded := encodeTestBlocks(t, blocksEntries)
	srcDir := filepath.Join(tmpDir, fmt.Sprintf("%d", sourceID))
	if err := os.MkdirAll(srcDir, 0750); err != nil {
		t.Fatal(err)
	}
	var idxBytes []byte
	var chunkBytes []byte
	offsets := make([]int64, len(encoded))
	for i, blk := range encoded {
		offsets[i] = int64(len(chunkBytes))
		meta := BlockMeta{
			MinTS:         blocksEntries[i][0].Timestamp.UnixNano(),
			MaxTS:         blocksEntries[i][2].Timestamp.UnixNano(),
			MinLevel:      model.LevelInfo,
			MaxLevel:      model.LevelInfo,
			StreamMask:    1 << uint8(model.StreamStdout),
			FileOffset:    offsets[i],
			CompressedLen: uint32(len(blk)),
			RecordCount:   3,
		}
		var rec [IndexRecordSize]byte
		MarshalIndexRecord(&rec, meta)
		idxBytes = append(idxBytes, rec[:]...)
		chunkBytes = append(chunkBytes, blk...)
	}
	if err := os.WriteFile(filepath.Join(srcDir, date+".chunk"), chunkBytes, 0640); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, date+".idx"), idxBytes, 0640); err != nil {
		t.Fatal(err)
	}

	engine, err := NewLogQueryEngine(LogQueryEngineConfig{BaseDir: tmpDir})
	if err != nil {
		t.Fatal(err)
	}

	recordID := func(block, rec int) string {
		return fmt.Sprintf("%s:%d:%d", date, offsets[block], rec)
	}

	res, targetIdx, err := engine.ReadContext(context.Background(), sourceID, recordID(2, 1), 6, 6)
	if err != nil {
		t.Fatalf("ReadContext failed: %v", err)
	}
	if len(res) != 13 || targetIdx != 6 {
		t.Fatalf("expected 13 records with target index 6, got %d/%d", len(res), targetIdx)
	}
	if res[targetIdx].ID != recordID(2, 1) {
		t.Fatalf("target ID = %q, want %q", res[targetIdx].ID, recordID(2, 1))
	}
	wantFirst := "block-0-rec-1"
	wantLast := "block-4-rec-1"
	if res[0].Line != wantFirst || res[len(res)-1].Line != wantLast {
		t.Fatalf("range mismatch: first=%q last=%q", res[0].Line, res[len(res)-1].Line)
	}

	startRes, startIdx, err := engine.ReadContext(context.Background(), sourceID, recordID(0, 0), 6, 6)
	if err != nil {
		t.Fatal(err)
	}
	if len(startRes) != 7 || startIdx != 0 || startRes[0].Line != "block-0-rec-0" {
		t.Fatalf("start clamp mismatch: len=%d idx=%d first=%q", len(startRes), startIdx, startRes[0].Line)
	}

	endRes, endIdx, err := engine.ReadContext(context.Background(), sourceID, recordID(4, 2), 6, 6)
	if err != nil {
		t.Fatal(err)
	}
	if len(endRes) != 7 || endIdx != 6 || endRes[6].Line != "block-4-rec-2" {
		t.Fatalf("end clamp mismatch: len=%d idx=%d last=%q", len(endRes), endIdx, endRes[len(endRes)-1].Line)
	}
}

func TestReadContext_MemEpochIDs(t *testing.T) {
	cache := NewTailCache(1, 50)
	base := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	var target TailEntry
	for i := 1; i <= 10; i++ {
		te := cache.Push(model.LogEntry{
			Timestamp: base.Add(time.Duration(i) * time.Second),
			SourceID:  "1",
			Level:     model.LevelInfo,
			Stream:    model.StreamStdout,
			Message:   []byte(fmt.Sprintf("mem line %d", i)),
		})
		if i == 5 {
			target = te
		}
	}
	if target.Epoch == 0 {
		t.Fatal("expected non-zero ring epoch")
	}

	engine, err := NewLogQueryEngine(LogQueryEngineConfig{
		BaseDir:   t.TempDir(),
		TailCache: cache,
	})
	if err != nil {
		t.Fatal(err)
	}

	searchRes, err := engine.Search(context.Background(), LogQuery{SourceID: 1, Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(searchRes.Entries) == 0 {
		t.Fatal("expected cached search results")
	}
	wantID := fmt.Sprintf("mem:%d:%d", target.Epoch, target.Seq)
	foundTarget := false
	for _, ent := range searchRes.Entries {
		if !strings.HasPrefix(ent.ID, fmt.Sprintf("mem:%d:", target.Epoch)) {
			t.Fatalf("unexpected mem ID shape %q", ent.ID)
		}
		if ent.ID == wantID {
			foundTarget = true
		}
	}
	if !foundTarget {
		t.Fatalf("search results missing target ID %q", wantID)
	}

	records, idx, err := engine.ReadContext(context.Background(), 1, wantID, 2, 2)
	if err != nil {
		t.Fatalf("ReadContext current ID failed: %v", err)
	}
	if len(records) != 5 || idx != 2 || records[idx].ID != wantID {
		t.Fatalf("unexpected context: len=%d idx=%d target=%q", len(records), idx, records[idx].ID)
	}

	// Evict source 1 by adding source 2, then recreate source 1 with a new epoch.
	time.Sleep(2 * time.Millisecond)
	cache.Push(model.LogEntry{
		Timestamp: base,
		SourceID:  "2",
		Message:   []byte("evictor"),
	})
	if cache.BufferedLines(1) != 0 {
		t.Fatal("expected source 1 ring to be evicted")
	}
	recreated := cache.Push(model.LogEntry{
		Timestamp: base.Add(20 * time.Second),
		SourceID:  "1",
		Message:   []byte("new episode"),
	})
	newID := fmt.Sprintf("mem:%d:%d", recreated.Epoch, recreated.Seq)
	if recreated.Epoch == target.Epoch {
		t.Fatalf("expected new ring epoch, still %d", recreated.Epoch)
	}
	if _, _, err := engine.ReadContext(context.Background(), 1, wantID, 2, 2); !errors.Is(err, ErrRecordNotFound) {
		t.Fatalf("stale epoch ID error = %v, want ErrRecordNotFound", err)
	}
	if _, idx, err := engine.ReadContext(context.Background(), 1, newID, 0, 0); err != nil || idx != 0 {
		t.Fatalf("new episode ID lookup failed: idx=%d err=%v", idx, err)
	}

	for _, malformed := range []string{"mem:5", "mem:", "mem:abc:1", "mem:1:xyz", "mem:1:2:3"} {
		if _, _, err := engine.ReadContext(context.Background(), 1, malformed, 0, 0); !errors.Is(err, ErrRecordNotFound) {
			t.Fatalf("malformed %q error = %v, want ErrRecordNotFound", malformed, err)
		}
	}
}

func TestEncodeRecordCursor_MemSeqFromLastSegment(t *testing.T) {
	for _, id := range []string{"mem:42", "mem:987654:42"} {
		cur := encodeRecordCursor(LogRecord{ID: id, TS: 12345})
		ts, tie, isMem, err := DecodeCursor(cur)
		if err != nil || ts != 12345 || tie != 42 || !isMem {
			t.Fatalf("id %q: ts=%d tie=%d isMem=%v err=%v", id, ts, tie, isMem, err)
		}
	}
}
