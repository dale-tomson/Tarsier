package logs

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dale-tomson/Tarsier/internal/model"
	"github.com/klauspost/compress/zstd"
)

func TestIndexRecord_RoundTripZeroAlloc(t *testing.T) {
	testCases := []BlockMeta{
		{
			MinTS:         1700000000000000000,
			MaxTS:         1700000060000000000,
			MinLevel:      model.LevelDebug,
			MaxLevel:      model.LevelFatal,
			StreamMask:    0x07, // NA, Stdout, Stderr
			FileOffset:    0,
			CompressedLen: 4096,
			RecordCount:   250,
		},
		{
			MinTS:         0,
			MaxTS:         0x7fffffffffffffff,
			MinLevel:      model.LevelUnknown,
			MaxLevel:      model.LevelUnknown,
			StreamMask:    0x00,
			FileOffset:    0x7fffffffffffffff,
			CompressedLen: 0xffffffff,
			RecordCount:   0xffffffff,
		},
	}

	for i, tc := range testCases {
		var buf [IndexRecordSize]byte
		MarshalIndexRecord(&buf, tc)

		decoded, err := UnmarshalIndexRecord(buf[:])
		if err != nil {
			t.Fatalf("case %d: UnmarshalIndexRecord failed: %v", i, err)
		}

		if decoded.MinTS != tc.MinTS ||
			decoded.MaxTS != tc.MaxTS ||
			decoded.MinLevel != tc.MinLevel ||
			decoded.MaxLevel != tc.MaxLevel ||
			decoded.StreamMask != tc.StreamMask ||
			decoded.FileOffset != tc.FileOffset ||
			decoded.CompressedLen != tc.CompressedLen ||
			decoded.RecordCount != tc.RecordCount {
			t.Fatalf("case %d round-trip mismatch:\nexpected: %+v\ngot:      %+v", i, tc, decoded)
		}
	}

	// Zero-allocation assertion
	var scratchBuf [IndexRecordSize]byte
	meta := testCases[0]

	allocs := testing.AllocsPerRun(1000, func() {
		MarshalIndexRecord(&scratchBuf, meta)
		m, err := UnmarshalIndexRecord(scratchBuf[:])
		if err != nil || m.MinTS != meta.MinTS {
			panic("mismatch")
		}
	})

	if allocs > 0 {
		t.Errorf("expected 0 allocs/op, got %.2f", allocs)
	}
}

func TestIndexReader_BinarySearchAndPruning(t *testing.T) {
	tmpDir := t.TempDir()
	sourceID := int64(101)
	dateStr := "2026-11-15"

	idxMgr := NewIndexManager(tmpDir)
	defer idxMgr.Close()

	const totalBlocks = 5000
	baseTime := time.Date(2026, 11, 15, 0, 0, 0, 0, time.UTC)
	blockDuration := 15 * time.Second // 5000 * 15s = 75,000s ~ 20.8 hours

	var expectedMatches []BlockMeta
	// Query target: 10-minute window between 12:00 and 12:10 UTC, Error level or higher, Stderr only
	targetStart := time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC).UnixNano()
	targetEnd := time.Date(2026, 11, 15, 12, 10, 0, 0, time.UTC).UnixNano()
	targetLevel := model.LevelError
	targetStreamMask := uint8(1 << model.StreamStderr)

	r := rand.New(rand.NewSource(42))

	var currentOffset int64
	for i := 0; i < totalBlocks; i++ {
		bStart := baseTime.Add(time.Duration(i) * blockDuration).UnixNano()
		bEnd := baseTime.Add(time.Duration(i+1)*blockDuration - time.Millisecond).UnixNano()

		// Vary levels: mostly Info (1..2), occasionally Error/Fatal spikes
		var minLvl, maxLvl model.Level
		if r.Float64() < 0.15 { // 15% have Error/Fatal
			minLvl = model.LevelInfo
			maxLvl = model.LevelError
		} else {
			minLvl = model.LevelDebug
			maxLvl = model.LevelInfo
		}

		// Vary streams: stdout, stderr, or both
		var streamMask uint8
		sChoice := r.Intn(3)
		switch sChoice {
		case 0:
			streamMask = 1 << model.StreamStdout
		case 1:
			streamMask = 1 << model.StreamStderr
		case 2:
			streamMask = (1 << model.StreamStdout) | (1 << model.StreamStderr)
		}

		compLen := uint32(4000 + r.Intn(2000))
		recCount := uint32(200 + r.Intn(100))

		meta := BlockMeta{
			SourceID:      sourceID,
			Date:          dateStr,
			MinTS:         bStart,
			MaxTS:         bEnd,
			MinLevel:      minLvl,
			MaxLevel:      maxLvl,
			StreamMask:    streamMask,
			FileOffset:    currentOffset,
			CompressedLen: compLen,
			RecordCount:   recCount,
		}

		if err := idxMgr.AppendBlock(meta); err != nil {
			t.Fatalf("AppendBlock %d failed: %v", i, err)
		}
		currentOffset += int64(compLen)

		// Check if this block should match our query
		overlapsTime := meta.MaxTS >= targetStart && meta.MinTS <= targetEnd
		matchesLevel := meta.MaxLevel >= targetLevel
		matchesStream := (meta.StreamMask & targetStreamMask) != 0

		if overlapsTime && matchesLevel && matchesStream {
			expectedMatches = append(expectedMatches, meta)
		}
	}

	if err := idxMgr.Sync(); err != nil {
		t.Fatalf("Sync failed: %v", err)
	}

	reader := NewIndexReader(tmpDir)

	// Execute search with latency measurement
	startTimer := time.Now()
	results, err := reader.SearchBlocks(BlockQuery{
		SourceID:   sourceID,
		FromTS:     targetStart,
		ToTS:       targetEnd,
		MinLevel:   targetLevel,
		StreamMask: targetStreamMask,
		Descending: false,
	})
	elapsed := time.Since(startTimer)

	if err != nil {
		t.Fatalf("SearchBlocks failed: %v", err)
	}

	t.Logf("SearchBlocks completed in %s, found %d matches (expected %d)", elapsed, len(results), len(expectedMatches))

	// Sanity bound to catch severe regressions (e.g. deadlocks, infinite loops) without tripping on CI I/O jitter under -race
	if elapsed > 50*time.Millisecond {
		t.Errorf("SearchBlocks took %s, expected < 50ms", elapsed)
	}

	if len(results) != len(expectedMatches) {
		t.Fatalf("result count mismatch: got %d, expected %d", len(results), len(expectedMatches))
	}

	for i, cand := range results {
		exp := expectedMatches[i]
		if cand.Meta.FileOffset != exp.FileOffset {
			t.Fatalf("result %d offset mismatch: got %d, exp %d", i, cand.Meta.FileOffset, exp.FileOffset)
		}
		if cand.Meta.MinTS != exp.MinTS || cand.Meta.MaxTS != exp.MaxTS {
			t.Fatalf("result %d TS mismatch: got [%d, %d], exp [%d, %d]", i, cand.Meta.MinTS, cand.Meta.MaxTS, exp.MinTS, exp.MaxTS)
		}
	}

	// Verify Descending query reverses exact results
	descResults, err := reader.SearchBlocks(BlockQuery{
		SourceID:   sourceID,
		FromTS:     targetStart,
		ToTS:       targetEnd,
		MinLevel:   targetLevel,
		StreamMask: targetStreamMask,
		Descending: true,
	})
	if err != nil {
		t.Fatalf("SearchBlocks Descending failed: %v", err)
	}
	if len(descResults) != len(expectedMatches) {
		t.Fatalf("descending count mismatch: got %d, expected %d", len(descResults), len(expectedMatches))
	}
	for i := range descResults {
		exp := expectedMatches[len(expectedMatches)-1-i]
		if descResults[i].Meta.FileOffset != exp.FileOffset {
			t.Fatalf("descending result %d offset mismatch: got %d, exp %d", i, descResults[i].Meta.FileOffset, exp.FileOffset)
		}
	}
}

func TestIndexManager_CrashRecoveryAndTornTail(t *testing.T) {
	tmpDir := t.TempDir()
	sourceID := int64(77)
	dateStr := "2026-11-15"

	idxMgr := NewIndexManager(tmpDir)

	chunkCfg := ChunkWriterConfig{
		BaseDir:          tmpDir,
		Now:              func() time.Time { return time.Date(2026, 11, 15, 14, 0, 0, 0, time.UTC) },
		BlockTargetBytes: 65536,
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

	// 1. Write 5 blocks cleanly
	for i := 0; i < 5; i++ {
		_ = chunkMgr.Write(model.LogEntry{
			Timestamp: baseTime.Add(time.Duration(i*10) * time.Second),
			SourceID:  fmt.Sprintf("%d", sourceID),
			Level:     model.LevelInfo,
			Message:   []byte(fmt.Sprintf("clean block %d - %s", i, string(make([]byte, 120)))),
		})
		_ = chunkMgr.Flush()
	}

	_ = chunkMgr.Close(context.Background())
	_ = idxMgr.Close()

	chunkPath := filepath.Join(tmpDir, fmt.Sprintf("%d", sourceID), dateStr+".chunk")
	idxPath := filepath.Join(tmpDir, fmt.Sprintf("%d", sourceID), dateStr+".idx")

	// 2. Append a 6th valid block to .chunk directly without indexing it
	enc, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatalf("NewWriter failed: %v", err)
	}

	var block6Raw []byte
	block6Raw = make([]byte, BlockHeaderSize)
	b6TS := baseTime.Add(60 * time.Second)
	entry6 := model.LogEntry{
		Timestamp: b6TS,
		SourceID:  fmt.Sprintf("%d", sourceID),
		Level:     model.LevelError,
		Stream:    model.StreamStderr,
		Message:   []byte("sixth unindexed block message"),
	}
	block6Raw = EncodeRecord(block6Raw, entry6)
	EncodeBlockHeader(block6Raw[:BlockHeaderSize], 1, uint32(len(block6Raw)))
	comp6 := enc.EncodeAll(block6Raw, nil)

	fChunk, err := os.OpenFile(chunkPath, os.O_WRONLY|os.O_APPEND, 0640)
	if err != nil {
		t.Fatalf("open chunk failed: %v", err)
	}
	if _, err := fChunk.Write(comp6); err != nil {
		t.Fatalf("write chunk 6 failed: %v", err)
	}
	fChunk.Close()

	// 3. Append 17 torn garbage bytes to .idx
	fIdx, err := os.OpenFile(idxPath, os.O_WRONLY|os.O_APPEND, 0640)
	if err != nil {
		t.Fatalf("open idx failed: %v", err)
	}
	tornBytes := []byte("torn garbage data")
	if len(tornBytes) != 17 {
		t.Fatalf("expected 17 bytes, got %d", len(tornBytes))
	}
	if _, err := fIdx.Write(tornBytes); err != nil {
		t.Fatalf("write torn bytes failed: %v", err)
	}
	fIdx.Close()

	// 4. Run RepairIfNeeded
	if err := RepairIfNeeded(chunkPath, idxPath); err != nil {
		t.Fatalf("RepairIfNeeded failed: %v", err)
	}

	// 5. Verify index now has exactly 6 records
	idxBytes, err := os.ReadFile(idxPath)
	if err != nil {
		t.Fatalf("read idx failed: %v", err)
	}
	if len(idxBytes)%IndexRecordSize != 0 {
		t.Fatalf("idx size %d is not a multiple of %d", len(idxBytes), IndexRecordSize)
	}
	numRecs := len(idxBytes) / IndexRecordSize
	if numRecs != 6 {
		t.Fatalf("expected 6 recovered records, got %d", numRecs)
	}

	// 6. Search for the 6th block
	reader := NewIndexReader(tmpDir)
	results, err := reader.SearchBlocks(BlockQuery{
		SourceID:   sourceID,
		FromTS:     b6TS.UnixNano(),
		ToTS:       b6TS.UnixNano(),
		MinLevel:   model.LevelError,
		StreamMask: 1 << model.StreamStderr,
	})
	if err != nil {
		t.Fatalf("SearchBlocks failed: %v", err)
	}
	if len(results) != 1 {
		t.Fatalf("expected 1 result for 6th block, got %d", len(results))
	}
	if results[0].Meta.RecordCount != 1 {
		t.Errorf("expected 1 record in 6th block, got %d", results[0].Meta.RecordCount)
	}
	if results[0].Meta.MaxLevel != model.LevelError {
		t.Errorf("expected LevelError, got %v", results[0].Meta.MaxLevel)
	}
}

func TestIndexManager_ReleaseFile(t *testing.T) {
	dir := t.TempDir()
	mgr := NewIndexManager(dir)
	defer mgr.Close()

	meta := BlockMeta{
		SourceID:    5,
		Date:        "2026-11-15",
		MinTS:       1,
		MaxTS:       2,
		RecordCount: 1,
	}
	if err := mgr.AppendBlock(meta); err != nil {
		t.Fatal(err)
	}
	idxPath := filepath.Join(dir, "5", "2026-11-15.idx")
	if err := mgr.ReleaseFile(5, "2026-11-15"); err != nil {
		t.Fatal(err)
	}
	if len(mgr.openFiles) != 0 {
		t.Fatalf("expected idx handle released")
	}
	if err := os.Remove(idxPath); err != nil {
		t.Fatal(err)
	}
	if err := mgr.AppendBlock(meta); err != nil {
		t.Fatal(err)
	}
	if info, err := os.Stat(idxPath); err != nil || info.Size() != IndexRecordSize {
		t.Fatalf("expected fresh idx file: %v", err)
	}
}

func BenchmarkIndexReader_Search5000Blocks(b *testing.B) {
	tmpDir := b.TempDir()
	sourceID := int64(999)
	dateStr := "2026-11-15"

	idxMgr := NewIndexManager(tmpDir)
	defer idxMgr.Close()

	baseTime := time.Date(2026, 11, 15, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 5000; i++ {
		meta := BlockMeta{
			SourceID:      sourceID,
			Date:          dateStr,
			MinTS:         baseTime.Add(time.Duration(i*10) * time.Second).UnixNano(),
			MaxTS:         baseTime.Add(time.Duration(i*10+9) * time.Second).UnixNano(),
			MinLevel:      model.LevelInfo,
			MaxLevel:      model.LevelError,
			StreamMask:    1 << model.StreamStdout,
			FileOffset:    int64(i * 4096),
			CompressedLen: 4096,
			RecordCount:   200,
		}
		_ = idxMgr.AppendBlock(meta)
	}
	_ = idxMgr.Sync()

	reader := NewIndexReader(tmpDir)
	qStart := baseTime.Add(2500 * 10 * time.Second).UnixNano()
	qEnd := baseTime.Add(2550 * 10 * time.Second).UnixNano()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := reader.SearchBlocks(BlockQuery{
			SourceID:   sourceID,
			FromTS:     qStart,
			ToTS:       qEnd,
			MinLevel:   model.LevelInfo,
			StreamMask: 1 << model.StreamStdout,
		})
		if err != nil {
			b.Fatal(err)
		}
	}
}

func encodeTestBlocks(t *testing.T, entriesPerBlock [][]model.LogEntry) [][]byte {
	t.Helper()
	enc, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatalf("zstd.NewWriter failed: %v", err)
	}
	defer enc.Close()
	blocks := make([][]byte, 0, len(entriesPerBlock))
	for _, entries := range entriesPerBlock {
		raw := make([]byte, BlockHeaderSize)
		for _, e := range entries {
			raw = EncodeRecord(raw, e)
		}
		EncodeBlockHeader(raw[:BlockHeaderSize], uint32(len(entries)), uint32(len(raw)))
		blocks = append(blocks, enc.EncodeAll(raw, nil))
	}
	return blocks
}

func writeChunkAndIdx(t *testing.T, srcDir, date string, blocks [][]byte, indexed int) (int64, int64) {
	t.Helper()
	if err := os.MkdirAll(srcDir, 0750); err != nil {
		t.Fatal(err)
	}
	var offset int64
	var idxBytes []byte
	for i, blk := range blocks {
		if i < indexed {
			meta := BlockMeta{
				MinTS:         time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC).UnixNano(),
				MaxTS:         time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC).UnixNano(),
				FileOffset:    offset,
				CompressedLen: uint32(len(blk)),
				RecordCount:   1,
			}
			var rec [IndexRecordSize]byte
			MarshalIndexRecord(&rec, meta)
			idxBytes = append(idxBytes, rec[:]...)
		}
		offset += int64(len(blk))
	}
	chunkPath := filepath.Join(srcDir, date+".chunk")
	if err := os.WriteFile(chunkPath, bytesConcat(blocks...), 0640); err != nil {
		t.Fatal(err)
	}
	if indexed > 0 {
		if err := os.WriteFile(filepath.Join(srcDir, date+".idx"), idxBytes, 0640); err != nil {
			t.Fatal(err)
		}
	}
	return offset, int64(len(idxBytes))
}

func bytesConcat(parts ...[]byte) []byte {
	var out []byte
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

func searchBlockCount(t *testing.T, baseDir string, sourceID int64, ts int64) int {
	t.Helper()
	reader := NewIndexReader(baseDir)
	res, err := reader.SearchBlocks(BlockQuery{
		SourceID: sourceID,
		FromTS:   ts - int64(time.Hour),
		ToTS:     ts + int64(time.Hour),
	})
	if err != nil {
		t.Fatalf("SearchBlocks failed: %v", err)
	}
	return len(res)
}

func mapTestBlocks(baseTime time.Time) [][]model.LogEntry {
	mk := func(offset int, msg string) model.LogEntry {
		return model.LogEntry{
			Timestamp: baseTime.Add(time.Duration(offset) * time.Second),
			SourceID:  "1",
			Level:     model.LevelInfo,
			Message:   []byte(msg),
		}
	}
	return [][]model.LogEntry{
		{mk(0, "block one")},
		{mk(1, "block two")},
		{mk(2, "block three")},
	}
}

func TestRepairAll_RecoversMultipleSourcesAndTornTail(t *testing.T) {
	baseTime := time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC)
	date := "2026-11-15"

	t.Run("multiple_sources_unindexed", func(t *testing.T) {
		tmp := t.TempDir()
		blocks := encodeTestBlocks(t, mapTestBlocks(baseTime)[:2])
		for _, sid := range []string{"1", "2"} {
			writeChunkAndIdx(t, filepath.Join(tmp, sid), date, blocks, 0)
		}
		checked, err := RepairAll(tmp)
		if err != nil {
			t.Fatalf("RepairAll error: %v", err)
		}
		if checked != 2 {
			t.Fatalf("expected 2 checked files, got %d", checked)
		}
		for _, sid := range []int64{1, 2} {
			idxInfo, err := os.Stat(filepath.Join(tmp, fmt.Sprintf("%d", sid), date+".idx"))
			if err != nil {
				t.Fatalf("source %d idx missing: %v", sid, err)
			}
			if idxInfo.Size() != 2*IndexRecordSize {
				t.Fatalf("source %d idx size: got %d", sid, idxInfo.Size())
			}
			if got := searchBlockCount(t, tmp, sid, baseTime.UnixNano()); got != 2 {
				t.Fatalf("source %d search blocks: got %d, want 2", sid, got)
			}
		}
	})

	t.Run("torn_partial_idx", func(t *testing.T) {
		tmp := t.TempDir()
		srcDir := filepath.Join(tmp, "1")
		blocks := encodeTestBlocks(t, mapTestBlocks(baseTime)[:2])
		writeChunkAndIdx(t, srcDir, date, blocks, 1)
		f, err := os.OpenFile(filepath.Join(srcDir, date+".idx"), os.O_WRONLY|os.O_APPEND, 0640)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write([]byte("1234567890")); err != nil {
			t.Fatal(err)
		}
		f.Close()

		if _, err := RepairAll(tmp); err != nil {
			t.Fatalf("RepairAll error: %v", err)
		}
		idxInfo, err := os.Stat(filepath.Join(srcDir, date+".idx"))
		if err != nil {
			t.Fatal(err)
		}
		if idxInfo.Size() != 2*IndexRecordSize {
			t.Fatalf("idx size after repair: got %d, want %d", idxInfo.Size(), 2*IndexRecordSize)
		}
		if got := searchBlockCount(t, tmp, 1, baseTime.UnixNano()); got != 2 {
			t.Fatalf("search blocks: got %d, want 2", got)
		}
	})

	t.Run("idx_past_chunk_eof", func(t *testing.T) {
		tmp := t.TempDir()
		srcDir := filepath.Join(tmp, "1")
		blocks := encodeTestBlocks(t, mapTestBlocks(baseTime)[:1])
		writeChunkAndIdx(t, srcDir, date, blocks, 0)
		meta := BlockMeta{
			MinTS:         baseTime.UnixNano(),
			MaxTS:         baseTime.UnixNano(),
			FileOffset:    0,
			CompressedLen: uint32(len(blocks[0]) + 100),
			RecordCount:   1,
		}
		var rec [IndexRecordSize]byte
		MarshalIndexRecord(&rec, meta)
		if err := os.WriteFile(filepath.Join(srcDir, date+".idx"), rec[:], 0640); err != nil {
			t.Fatal(err)
		}

		if _, err := RepairAll(tmp); err != nil {
			t.Fatalf("RepairAll error: %v", err)
		}
		idxInfo, err := os.Stat(filepath.Join(srcDir, date+".idx"))
		if err != nil {
			t.Fatal(err)
		}
		if idxInfo.Size() != IndexRecordSize {
			t.Fatalf("idx size: got %d, want %d", idxInfo.Size(), IndexRecordSize)
		}
		if got := searchBlockCount(t, tmp, 1, baseTime.UnixNano()); got != 1 {
			t.Fatalf("search blocks: got %d, want 1", got)
		}
	})

	t.Run("torn_chunk_trailing_bytes", func(t *testing.T) {
		tmp := t.TempDir()
		srcDir := filepath.Join(tmp, "1")
		blocks := encodeTestBlocks(t, mapTestBlocks(baseTime)[:1])
		validLen, _ := writeChunkAndIdx(t, srcDir, date, blocks, 0)
		f, err := os.OpenFile(filepath.Join(srcDir, date+".chunk"), os.O_WRONLY|os.O_APPEND, 0640)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write([]byte("trailing garbage bytes")); err != nil {
			t.Fatal(err)
		}
		f.Close()

		if _, err := RepairAll(tmp); err != nil {
			t.Fatalf("RepairAll error: %v", err)
		}
		chunkInfo, err := os.Stat(filepath.Join(srcDir, date+".chunk"))
		if err != nil {
			t.Fatal(err)
		}
		if chunkInfo.Size() != validLen {
			t.Fatalf("chunk size: got %d, want %d", chunkInfo.Size(), validLen)
		}
		if got := searchBlockCount(t, tmp, 1, baseTime.UnixNano()); got != 1 {
			t.Fatalf("search blocks: got %d, want 1", got)
		}
	})
}

func TestRepairIfNeeded_ReadsTailWithoutFullFileLoad(t *testing.T) {
	tmp := t.TempDir()
	baseTime := time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC)
	date := "2026-11-15"
	srcDir := filepath.Join(tmp, "7")

	blocks := encodeTestBlocks(t, mapTestBlocks(baseTime))
	_, _ = writeChunkAndIdx(t, srcDir, date, blocks, 2)

	chunkPath := filepath.Join(srcDir, date+".chunk")
	idxPath := filepath.Join(srcDir, date+".idx")
	if err := RepairIfNeeded(chunkPath, idxPath); err != nil {
		t.Fatalf("RepairIfNeeded failed: %v", err)
	}

	data, err := os.ReadFile(idxPath)
	if err != nil {
		t.Fatal(err)
	}
	if len(data) != 3*IndexRecordSize {
		t.Fatalf("idx records: got %d, want 3", len(data)/IndexRecordSize)
	}
	first, _ := UnmarshalIndexRecord(data[0:IndexRecordSize])
	second, _ := UnmarshalIndexRecord(data[IndexRecordSize : 2*IndexRecordSize])
	third, _ := UnmarshalIndexRecord(data[2*IndexRecordSize : 3*IndexRecordSize])
	if first.FileOffset != 0 || second.FileOffset != int64(len(blocks[0])) || third.FileOffset != int64(len(blocks[0])+len(blocks[1])) {
		t.Fatalf("unexpected offsets: %d, %d, %d", first.FileOffset, second.FileOffset, third.FileOffset)
	}
	if got := searchBlockCount(t, tmp, 7, baseTime.UnixNano()); got != 3 {
		t.Fatalf("search blocks: got %d, want 3", got)
	}
}

func TestIndexManager_AppendErrorsCounter(t *testing.T) {
	baseDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(baseDir, "9"), []byte("blocker"), 0640); err != nil {
		t.Fatal(err)
	}
	mgr := NewIndexManager(baseDir)
	if err := mgr.AppendBlock(BlockMeta{SourceID: 9, Date: "2026-11-15"}); err == nil {
		t.Fatal("expected AppendBlock error")
	}
	if got := mgr.AppendErrors(); got != 1 {
		t.Fatalf("AppendErrors: got %d, want 1", got)
	}
}

func TestSearchBlocks_OutOfOrderBlockTimestamps(t *testing.T) {
	tmp := t.TempDir()
	sourceID := int64(55)
	date := "2026-11-15"
	base := time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC).UnixNano()
	dir := filepath.Join(tmp, "55")
	if err := os.MkdirAll(dir, 0750); err != nil {
		t.Fatal(err)
	}

	metas := []BlockMeta{
		{MinTS: base + int64(100*time.Second), MaxTS: base + int64(200*time.Second), FileOffset: 0, CompressedLen: 100, RecordCount: 1},
		{MinTS: base + int64(10*time.Second), MaxTS: base + int64(20*time.Second), FileOffset: 100, CompressedLen: 100, RecordCount: 1},
		{MinTS: base + int64(30*time.Second), MaxTS: base + int64(40*time.Second), FileOffset: 200, CompressedLen: 100, RecordCount: 1},
	}
	data := make([]byte, len(metas)*IndexRecordSize)
	for i, meta := range metas {
		var rec [IndexRecordSize]byte
		MarshalIndexRecord(&rec, meta)
		copy(data[i*IndexRecordSize:], rec[:])
	}
	if err := os.WriteFile(filepath.Join(dir, date+".idx"), data, 0640); err != nil {
		t.Fatal(err)
	}

	reader := NewIndexReader(tmp)
	q := BlockQuery{
		SourceID: sourceID,
		FromTS:   base + int64(10*time.Second),
		ToTS:     base + int64(45*time.Second),
	}
	res, err := reader.SearchBlocks(q)
	if err != nil {
		t.Fatalf("SearchBlocks failed: %v", err)
	}
	if len(res) != 2 {
		t.Fatalf("expected 2 matching blocks, got %d: %+v", len(res), res)
	}
	if res[0].Meta.FileOffset != 100 || res[1].Meta.FileOffset != 200 {
		t.Fatalf("unexpected ascending offsets: %d, %d", res[0].Meta.FileOffset, res[1].Meta.FileOffset)
	}

	q.Descending = true
	res, err = reader.SearchBlocks(q)
	if err != nil {
		t.Fatalf("SearchBlocks descending failed: %v", err)
	}
	if len(res) != 2 || res[0].Meta.FileOffset != 200 || res[1].Meta.FileOffset != 100 {
		t.Fatalf("unexpected descending results: %+v", res)
	}
}

func TestIndexReader_IterBlocks_StopsEarly(t *testing.T) {
	tmp := t.TempDir()
	sourceID := int64(66)
	dir := filepath.Join(tmp, "66")
	if err := os.MkdirAll(dir, 0750); err != nil {
		t.Fatal(err)
	}
	for day := 13; day <= 15; day++ {
		date := fmt.Sprintf("2026-11-%02d", day)
		ts := time.Date(2026, 11, day, 12, 0, 0, 0, time.UTC).UnixNano()
		var rec [IndexRecordSize]byte
		MarshalIndexRecord(&rec, BlockMeta{
			MinTS: ts, MaxTS: ts, FileOffset: int64(day), CompressedLen: 100, RecordCount: 1,
		})
		if err := os.WriteFile(filepath.Join(dir, date+".idx"), rec[:], 0640); err != nil {
			t.Fatal(err)
		}
	}

	reader := NewIndexReader(tmp)
	yielded := 0
	var firstDate string
	err := reader.IterBlocks(BlockQuery{
		SourceID:   sourceID,
		FromTS:     time.Date(2026, 11, 12, 0, 0, 0, 0, time.UTC).UnixNano(),
		ToTS:       time.Date(2026, 11, 16, 0, 0, 0, 0, time.UTC).UnixNano(),
		Descending: true,
	}, func(cand CandidateBlock) (bool, error) {
		yielded++
		if firstDate == "" {
			firstDate = cand.Date
		}
		return false, nil
	})
	if err != nil {
		t.Fatalf("IterBlocks failed: %v", err)
	}
	if yielded != 1 {
		t.Fatalf("expected 1 yielded block, got %d", yielded)
	}
	if firstDate != "2026-11-15" {
		t.Fatalf("expected newest date first, got %q", firstDate)
	}
}
