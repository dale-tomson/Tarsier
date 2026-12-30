package ingest

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func openTestSpool(t *testing.T, dir string, segMax, maxTotal int64) *Spool {
	t.Helper()
	s, err := OpenSpool(SpoolConfig{Dir: dir, SegmentMaxBytes: segMax, MaxSpoolBytes: maxTotal})
	if err != nil {
		t.Fatalf("OpenSpool: %v", err)
	}
	return s
}

func readSegmentLines(t *testing.T, s *Spool, seq, offset int64) []string {
	t.Helper()
	r, err := s.OpenReader(seq, offset)
	if err != nil {
		t.Fatalf("OpenReader(%d, %d): %v", seq, offset, err)
	}
	defer func() {
		if err := r.Close(); err != nil {
			t.Errorf("reader close: %v", err)
		}
	}()
	var lines []string
	for {
		line, err := r.ReadLine()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("ReadLine: %v", err)
		}
		lines = append(lines, string(line))
	}
	return lines
}

func TestSpoolAppendAndRotateAtSizeBoundary(t *testing.T) {
	dir := t.TempDir()
	s := openTestSpool(t, dir, 100, 10_000)
	defer func() {
		if err := s.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()

	line := bytes.Repeat([]byte("a"), 49) // 50 bytes with newline
	if err := s.Append([][]byte{line, line}); err != nil {
		t.Fatalf("Append two lines: %v", err)
	}
	if s.Bytes() != 100 {
		t.Fatalf("Bytes = %d, want 100", s.Bytes())
	}
	if s.HasNewerSegment(1) {
		t.Fatalf("HasNewerSegment(1) = true before rotation")
	}

	if err := s.Append([][]byte{line}); err != nil {
		t.Fatalf("Append after boundary: %v", err)
	}
	if s.Bytes() != 150 {
		t.Fatalf("Bytes = %d, want 150", s.Bytes())
	}
	if !s.HasNewerSegment(1) {
		t.Fatalf("HasNewerSegment(1) = false after rotation")
	}
	if s.HasNewerSegment(2) {
		t.Fatalf("HasNewerSegment(2) = true for active segment")
	}
	if got := s.NextSegment(1); got != 2 {
		t.Fatalf("NextSegment(1) = %d, want 2", got)
	}

	info, err := os.Stat(filepath.Join(dir, "seg-000001.ndjson"))
	if err != nil {
		t.Fatalf("stat segment 1: %v", err)
	}
	if info.Size() != 100 {
		t.Fatalf("segment 1 size = %d, want 100", info.Size())
	}
	info, err = os.Stat(filepath.Join(dir, "seg-000002.ndjson"))
	if err != nil {
		t.Fatalf("stat segment 2: %v", err)
	}
	if info.Size() != 50 {
		t.Fatalf("segment 2 size = %d, want 50", info.Size())
	}

	if got := readSegmentLines(t, s, 1, 0); len(got) != 2 {
		t.Fatalf("segment 1 lines = %d, want 2", len(got))
	}
	if got := readSegmentLines(t, s, 2, 0); len(got) != 1 || len(got[0]) != 49 {
		t.Fatalf("segment 2 lines = %q, want one 49-byte line", got)
	}

	// Reopening keeps the segment sequence and byte accounting.
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened := openTestSpool(t, dir, 100, 10_000)
	defer func() {
		if err := reopened.Close(); err != nil {
			t.Errorf("Close reopened: %v", err)
		}
	}()
	if reopened.Bytes() != 150 {
		t.Fatalf("reopened Bytes = %d, want 150", reopened.Bytes())
	}
	if reopened.HasNewerSegment(2) {
		t.Fatalf("reopened HasNewerSegment(2) = true before append")
	}
	if err := reopened.Append([][]byte{bytes.Repeat([]byte("b"), 49)}); err != nil {
		t.Fatalf("reopened Append: %v", err)
	}
	if got := readSegmentLines(t, reopened, 2, 0); len(got) != 2 {
		t.Fatalf("segment 2 lines after reopen = %d, want 2", len(got))
	}
}

func TestSpoolTornTailRecovery(t *testing.T) {
	dir := t.TempDir()
	s := openTestSpool(t, dir, 1<<20, 1<<20)
	if err := s.Append([][]byte{[]byte("line-one"), []byte("line-two")}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	complete := int64(len("line-one\n") + len("line-two\n"))

	path := filepath.Join(dir, "seg-000001.ndjson")
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o640)
	if err != nil {
		t.Fatalf("open segment for torn write: %v", err)
	}
	if _, err := f.Write([]byte(`{"partial":`)); err != nil {
		t.Fatalf("write partial tail: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close segment: %v", err)
	}

	reopened := openTestSpool(t, dir, 1<<20, 1<<20)
	defer func() {
		if err := reopened.Close(); err != nil {
			t.Errorf("Close reopened: %v", err)
		}
	}()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat recovered segment: %v", err)
	}
	if info.Size() != complete {
		t.Fatalf("recovered size = %d, want %d", info.Size(), complete)
	}
	if reopened.Bytes() != complete {
		t.Fatalf("recovered Bytes = %d, want %d", reopened.Bytes(), complete)
	}
	if err := reopened.Append([][]byte{[]byte("line-three")}); err != nil {
		t.Fatalf("Append after recovery: %v", err)
	}
	got := readSegmentLines(t, reopened, 1, 0)
	want := []string{"line-one", "line-two", "line-three"}
	if len(got) != len(want) {
		t.Fatalf("lines = %q, want %q", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("lines[%d] = %q, want %q", i, got[i], want[i])
		}
	}
}

func TestSpoolTornTailRecoveryWithoutNewline(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "seg-000001.ndjson")
	if err := os.WriteFile(path, []byte("no-newline-anywhere"), 0o640); err != nil {
		t.Fatal(err)
	}
	s := openTestSpool(t, dir, 1<<20, 1<<20)
	defer func() {
		if err := s.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	if info.Size() != 0 || s.Bytes() != 0 {
		t.Fatalf("size = %d, Bytes = %d, want 0", info.Size(), s.Bytes())
	}
	if err := s.Append([][]byte{[]byte("fresh")}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if got := readSegmentLines(t, s, 1, 0); len(got) != 1 || got[0] != "fresh" {
		t.Fatalf("lines = %q, want [fresh]", got)
	}
}

func TestSpoolFullAndRecoveryAfterRemove(t *testing.T) {
	dir := t.TempDir()
	s := openTestSpool(t, dir, 50, 100)
	defer func() {
		if err := s.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()

	line := func(c byte) []byte { return bytes.Repeat([]byte{c}, 49) }
	if err := s.Append([][]byte{line('a')}); err != nil {
		t.Fatalf("Append a: %v", err)
	}
	if err := s.Append([][]byte{line('b')}); err != nil {
		t.Fatalf("Append b: %v", err)
	}
	if err := s.Append([][]byte{line('c')}); !errors.Is(err, ErrSpoolFull) {
		t.Fatalf("Append c error = %v, want ErrSpoolFull", err)
	}
	if s.RejectedFull() != 1 {
		t.Fatalf("RejectedFull = %d, want 1", s.RejectedFull())
	}
	if s.Bytes() != 100 {
		t.Fatalf("Bytes = %d, want 100", s.Bytes())
	}

	if err := s.Remove(2); !errors.Is(err, ErrSegmentActive) {
		t.Fatalf("Remove active segment error = %v, want ErrSegmentActive", err)
	}
	if err := s.Remove(1); err != nil {
		t.Fatalf("Remove consumed segment: %v", err)
	}
	if s.Bytes() != 50 {
		t.Fatalf("Bytes after remove = %d, want 50", s.Bytes())
	}
	if err := s.Append([][]byte{line('c')}); err != nil {
		t.Fatalf("Append after Remove: %v", err)
	}
	if s.Bytes() != 100 || s.RejectedFull() != 1 {
		t.Fatalf("state after recovery: Bytes=%d RejectedFull=%d", s.Bytes(), s.RejectedFull())
	}
	if err := s.Remove(1); err != nil {
		t.Fatalf("Remove already removed segment: %v", err)
	}
	if got := readSegmentLines(t, s, 3, 0); len(got) != 1 || len(got[0]) != 49 {
		t.Fatalf("segment 3 lines = %q, want one 49-byte line", got)
	}
}

func TestSpoolReaderStopsAtLastCompleteLine(t *testing.T) {
	dir := t.TempDir()
	s := openTestSpool(t, dir, 1<<20, 1<<20)
	defer func() {
		if err := s.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()
	if err := s.Append([][]byte{[]byte("first"), []byte("second")}); err != nil {
		t.Fatalf("Append: %v", err)
	}

	// Simulate an in-progress write leaving a partial line on disk.
	path := filepath.Join(dir, "seg-000001.ndjson")
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o640)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("third-partial")); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	r, err := s.OpenReader(1, 0)
	if err != nil {
		t.Fatalf("OpenReader: %v", err)
	}
	var got []string
	for {
		line, err := r.ReadLine()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("ReadLine: %v", err)
		}
		got = append(got, string(line))
	}
	if len(got) != 2 || got[0] != "first" || got[1] != "second" {
		t.Fatalf("lines = %q, want [first second]", got)
	}
	if r.Offset() != int64(len("first\nsecond\n")) {
		t.Fatalf("Offset = %d, want %d", r.Offset(), len("first\nsecond\n"))
	}
	if err := r.Close(); err != nil {
		t.Fatalf("Close reader: %v", err)
	}

	// Starting from a mid-file offset returns only later complete lines.
	offset := int64(len("first\n"))
	r2, err := s.OpenReader(1, offset)
	if err != nil {
		t.Fatalf("OpenReader at offset: %v", err)
	}
	line, err := r2.ReadLine()
	if err != nil || string(line) != "second" {
		t.Fatalf("ReadLine = (%q, %v), want (second, nil)", line, err)
	}
	if _, err := r2.ReadLine(); !errors.Is(err, io.EOF) {
		t.Fatalf("second ReadLine error = %v, want EOF", err)
	}
	if err := r2.Close(); err != nil {
		t.Fatalf("Close reader: %v", err)
	}
}

func TestSpoolReaderNeverReturnsPartialLineWhileAppending(t *testing.T) {
	dir := t.TempDir()
	s := openTestSpool(t, dir, 1<<20, 10<<20)
	defer func() {
		if err := s.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()

	const total = 300
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < total; i++ {
			line := fmt.Sprintf("event-%06d-%s", i, strings.Repeat("x", 40))
			if err := s.Append([][]byte{[]byte(line)}); err != nil {
				t.Errorf("Append: %v", err)
				return
			}
		}
	}()

	validate := func(line []byte) string {
		got := string(line)
		if len(got) != len("event-000000-")+40 {
			return fmt.Sprintf("partial or torn line length %d: %q", len(got), got)
		}
		if !strings.HasPrefix(got, "event-") || !strings.HasSuffix(got, strings.Repeat("x", 40)) {
			return fmt.Sprintf("malformed line: %q", got)
		}
		return ""
	}

	for {
		select {
		case <-done:
			goto final
		default:
		}
		r, err := s.OpenReader(1, 0)
		if err != nil {
			t.Fatalf("OpenReader: %v", err)
		}
		for {
			line, err := r.ReadLine()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatalf("ReadLine: %v", err)
			}
			if msg := validate(line); msg != "" {
				t.Fatalf("%s", msg)
			}
		}
		if err := r.Close(); err != nil {
			t.Fatalf("reader close: %v", err)
		}
	}

final:
	lines := readSegmentLines(t, s, 1, 0)
	if len(lines) != total {
		t.Fatalf("final line count = %d, want %d", len(lines), total)
	}
	for i, line := range lines {
		want := fmt.Sprintf("event-%06d-%s", i, strings.Repeat("x", 40))
		if line != want {
			t.Fatalf("line %d = %q, want %q", i, line, want)
		}
	}
}

func TestSpoolConcurrentAppendersDoNotInterleave(t *testing.T) {
	dir := t.TempDir()
	s := openTestSpool(t, dir, 1<<20, 10<<20)
	defer func() {
		if err := s.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()

	const (
		writers   = 8
		perWriter = 50
		padding   = "abcdefghijklmnopqrstuvwxyz012345"
	)
	var wg sync.WaitGroup
	wg.Add(writers)
	for g := 0; g < writers; g++ {
		go func(g int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				line := fmt.Sprintf("G%02d-L%03d-%s", g, i, padding)
				// Exercise multi-line batches under the same lock.
				if err := s.Append([][]byte{[]byte(line), []byte(line + "-b")}); err != nil {
					t.Errorf("Append: %v", err)
					return
				}
			}
		}(g)
	}
	wg.Wait()

	lines := readSegmentLines(t, s, 1, 0)
	if len(lines) != writers*perWriter*2 {
		t.Fatalf("line count = %d, want %d", len(lines), writers*perWriter*2)
	}
	seen := make(map[string]bool, len(lines))
	var expectedBytes int64
	for _, line := range lines {
		if seen[line] {
			t.Fatalf("duplicate or interleaved line %q", line)
		}
		seen[line] = true
		expectedBytes += int64(len(line)) + 1
		if strings.HasSuffix(line, "-b") {
			if !seen[strings.TrimSuffix(line, "-b")] {
				t.Fatalf("batch suffix line %q appeared before its base line", line)
			}
		}
	}
	if s.Bytes() != expectedBytes {
		t.Fatalf("Bytes = %d, want %d", s.Bytes(), expectedBytes)
	}
	for g := 0; g < writers; g++ {
		for i := 0; i < perWriter; i++ {
			base := fmt.Sprintf("G%02d-L%03d-%s", g, i, padding)
			if !seen[base] || !seen[base+"-b"] {
				t.Fatalf("missing lines for writer %d item %d", g, i)
			}
		}
	}
}

func TestSpoolAppendAfterClose(t *testing.T) {
	dir := t.TempDir()
	s := openTestSpool(t, dir, 1<<20, 1<<20)
	if err := s.Append([][]byte{[]byte("line")}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if err := s.Append([][]byte{[]byte("late")}); !errors.Is(err, ErrSpoolClosed) {
		t.Fatalf("Append after Close error = %v, want ErrSpoolClosed", err)
	}
}
