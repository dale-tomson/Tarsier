package logs

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dale-tomson/Tarsier/internal/model"
)

func TestDecodeBounds_RejectsOversizedLengths(t *testing.T) {
	t.Run("DecodeBlock_RecordCount", func(t *testing.T) {
		raw := make([]byte, 64)
		EncodeBlockHeader(raw[:BlockHeaderSize], 0xFFFFFFFF, 32)
		if _, err := DecodeBlock(raw, ""); !errors.Is(err, ErrCorruptBlock) {
			t.Fatalf("expected ErrCorruptBlock, got %v", err)
		}
	})

	t.Run("DecodeBlock_UncompressedLen", func(t *testing.T) {
		raw := make([]byte, BlockHeaderSize)
		EncodeBlockHeader(raw[:BlockHeaderSize], 1, MaxUncompressedBlockLen+1)
		if _, err := DecodeBlock(raw, ""); !errors.Is(err, ErrCorruptBlock) {
			t.Fatalf("expected ErrCorruptBlock, got %v", err)
		}
	})

	t.Run("parseBlockRecordViews_RecordCount", func(t *testing.T) {
		raw := make([]byte, 64)
		EncodeBlockHeader(raw[:BlockHeaderSize], 2, 32)
		if _, err := parseBlockRecordViews(raw); !errors.Is(err, ErrCorruptBlock) {
			t.Fatalf("expected ErrCorruptBlock, got %v", err)
		}
	})

	t.Run("parseBlockRecordViews_HugeRecordCount", func(t *testing.T) {
		raw := make([]byte, 64)
		EncodeBlockHeader(raw[:BlockHeaderSize], 0xFFFFFFFF, 32)
		if _, err := parseBlockRecordViews(raw); !errors.Is(err, ErrCorruptBlock) {
			t.Fatalf("expected ErrCorruptBlock, got %v", err)
		}
	})
}

func writeCraftedIndex(t *testing.T, baseDir string, sourceID int64, date string, meta BlockMeta) {
	t.Helper()
	dir := filepath.Join(baseDir, "1")
	if err := os.MkdirAll(dir, 0750); err != nil {
		t.Fatal(err)
	}
	meta.SourceID = sourceID
	meta.Date = date
	if meta.MinTS == 0 {
		meta.MinTS = time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC).UnixNano()
	}
	if meta.MaxTS == 0 {
		meta.MaxTS = meta.MinTS
	}
	var rec [IndexRecordSize]byte
	MarshalIndexRecord(&rec, meta)
	if err := os.WriteFile(filepath.Join(dir, date+".idx"), rec[:], 0640); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, date+".chunk"), nil, 0640); err != nil {
		t.Fatal(err)
	}
}

func TestSearch_RejectsOversizedCompressedLen(t *testing.T) {
	baseDir := t.TempDir()
	ts := time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC).UnixNano()
	writeCraftedIndex(t, baseDir, 1, "2026-11-15", BlockMeta{
		MinTS:         ts,
		MaxTS:         ts,
		MinLevel:      model.LevelInfo,
		MaxLevel:      model.LevelInfo,
		FileOffset:    0,
		CompressedLen: MaxCompressedBlockLen + 1,
		RecordCount:   1,
	})

	engine, err := NewLogQueryEngine(LogQueryEngineConfig{BaseDir: baseDir})
	if err != nil {
		t.Fatal(err)
	}
	res, err := engine.Search(context.Background(), LogQuery{
		SourceID: 1,
		FromTS:   ts,
		ToTS:     ts,
		Limit:    10,
	})
	if err != nil {
		t.Fatalf("Search returned error: %v", err)
	}
	if len(res.Entries) != 0 {
		t.Fatalf("expected oversized block to be skipped, got %d entries", len(res.Entries))
	}
}

func TestReadContext_RejectsOversizedCompressedLen(t *testing.T) {
	baseDir := t.TempDir()
	ts := time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC).UnixNano()
	writeCraftedIndex(t, baseDir, 1, "2026-11-15", BlockMeta{
		MinTS:         ts,
		MaxTS:         ts,
		MinLevel:      model.LevelInfo,
		MaxLevel:      model.LevelInfo,
		FileOffset:    0,
		CompressedLen: MaxCompressedBlockLen + 1,
		RecordCount:   1,
	})

	engine, err := NewLogQueryEngine(LogQueryEngineConfig{BaseDir: baseDir})
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = engine.ReadContext(context.Background(), 1, "2026-11-15:0:0", 5, 5)
	if !errors.Is(err, ErrCorruptBlock) {
		t.Fatalf("expected ErrCorruptBlock, got %v", err)
	}
}

func TestNewChunkWriterManager_ClampsBlockTargetBytes(t *testing.T) {
	mgr, err := NewChunkWriterManager(ChunkWriterConfig{
		BaseDir:          t.TempDir(),
		BlockTargetBytes: MaxUncompressedBlockLen * 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close(context.Background())
	if mgr.cfg.BlockTargetBytes > MaxUncompressedBlockLen-BlockHeaderSize {
		t.Fatalf("BlockTargetBytes was not clamped: %d", mgr.cfg.BlockTargetBytes)
	}
}
