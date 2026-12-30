package ingest

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	spoolFilePrefix   = "seg-"
	spoolFileSuffix   = ".ndjson"
	spoolBufferSize   = 64 * 1024
	spoolSyncInterval = time.Second

	defaultSegmentMaxBytes = 8 * 1024 * 1024
	defaultMaxSpoolBytes   = 256 * 1024 * 1024
)

var (
	// ErrSpoolFull is returned when an append would exceed max_spool_bytes.
	ErrSpoolFull = errors.New("ingest: spool full")
	// ErrSpoolClosed is returned when appending to a closed spool.
	ErrSpoolClosed = errors.New("ingest: spool closed")
	// ErrSegmentActive is returned when removing the segment currently being written.
	ErrSegmentActive = errors.New("ingest: cannot remove active segment")
	// ErrLineTooLong is returned when a segment line exceeds the 64 KB reader buffer.
	ErrLineTooLong = errors.New("ingest: spool line too long")
)

// SpoolConfig configures the append-only spool.
type SpoolConfig struct {
	Dir             string
	SegmentMaxBytes int64
	MaxSpoolBytes   int64
}

// Spool is an append-only, segmented NDJSON file store.
type Spool struct {
	dir             string
	segmentMaxBytes int64
	maxSpoolBytes   int64

	mu     sync.Mutex
	seq    int64
	file   *os.File
	writer *bufio.Writer
	size   int64 // current segment bytes
	dirty  bool
	closed bool

	totalBytes atomic.Int64
	rejected   atomic.Uint64

	stopCh chan struct{}
	wg     sync.WaitGroup
}

// OpenSpool opens or creates the spool directory, recovers a torn tail on the highest segment,
// and starts the periodic fsync goroutine.
func OpenSpool(cfg SpoolConfig) (*Spool, error) {
	if strings.TrimSpace(cfg.Dir) == "" {
		return nil, errors.New("ingest: spool directory is required")
	}
	segMax := cfg.SegmentMaxBytes
	if segMax <= 0 {
		segMax = defaultSegmentMaxBytes
	}
	maxTotal := cfg.MaxSpoolBytes
	if maxTotal <= 0 {
		maxTotal = defaultMaxSpoolBytes
	}

	dir := cfg.Dir
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, fmt.Errorf("create spool directory: %w", err)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read spool directory: %w", err)
	}
	var highest int64
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if seq, ok := parseSegmentName(entry.Name()); ok && seq > highest {
			highest = seq
		}
	}
	if highest == 0 {
		highest = 1
	}

	f, err := os.OpenFile(filepath.Join(dir, segmentName(highest)), os.O_RDWR|os.O_APPEND|os.O_CREATE, 0o640)
	if err != nil {
		return nil, fmt.Errorf("open spool segment %d: %w", highest, err)
	}
	size, err := recoverTornTail(f)
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("recover spool segment %d: %w", highest, err)
	}

	s := &Spool{
		dir:             dir,
		segmentMaxBytes: segMax,
		maxSpoolBytes:   maxTotal,
		seq:             highest,
		file:            f,
		writer:          bufio.NewWriterSize(f, spoolBufferSize),
		size:            size,
		stopCh:          make(chan struct{}),
	}
	if err := s.recomputeTotalLocked(); err != nil {
		_ = f.Close()
		return nil, err
	}

	s.wg.Add(1)
	go s.syncLoop()
	return s, nil
}

// Append writes each line followed by a newline and flushes before returning.
// Each line must not already end with a newline.
func (s *Spool) Append(lines [][]byte) error {
	if len(lines) == 0 {
		return nil
	}
	var payloadSize int64
	for _, line := range lines {
		payloadSize += int64(len(line)) + 1
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrSpoolClosed
	}
	if s.totalBytes.Load()+payloadSize > s.maxSpoolBytes {
		s.rejected.Add(1)
		return ErrSpoolFull
	}
	if s.size > 0 && s.size+payloadSize > s.segmentMaxBytes {
		if err := s.rotateLocked(); err != nil {
			return err
		}
	}

	for _, line := range lines {
		if _, err := s.writer.Write(line); err != nil {
			return fmt.Errorf("write spool line: %w", err)
		}
		if err := s.writer.WriteByte('\n'); err != nil {
			return fmt.Errorf("write spool newline: %w", err)
		}
	}
	if err := s.writer.Flush(); err != nil {
		return fmt.Errorf("flush spool segment: %w", err)
	}

	s.size += payloadSize
	s.totalBytes.Add(payloadSize)
	s.dirty = true
	return nil
}

// Close flushes, fsyncs, and closes the active segment and stops the sync goroutine.
func (s *Spool) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.mu.Unlock()

	close(s.stopCh)
	s.wg.Wait()

	s.mu.Lock()
	defer s.mu.Unlock()
	var errs []error
	if s.writer != nil {
		if err := s.writer.Flush(); err != nil {
			errs = append(errs, fmt.Errorf("flush spool on close: %w", err))
		}
	}
	if s.file != nil {
		if err := s.file.Sync(); err != nil {
			errs = append(errs, fmt.Errorf("sync spool on close: %w", err))
		}
		if err := s.file.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close spool segment: %w", err))
		}
		s.file = nil
	}
	s.writer = nil
	return errors.Join(errs...)
}

// Bytes returns the total bytes stored across all segments.
func (s *Spool) Bytes() int64 {
	return s.totalBytes.Load()
}

// RejectedFull returns the number of appends rejected due to the disk cap.
func (s *Spool) RejectedFull() uint64 {
	return s.rejected.Load()
}

// HasNewerSegment reports whether a segment newer than seq exists.
func (s *Spool) HasNewerSegment(seq int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.seq > seq
}

// NextSegment returns the segment sequence following seq.
func (s *Spool) NextSegment(seq int64) int64 {
	return seq + 1
}

// Remove deletes a fully consumed segment and releases its bytes from the cap.
func (s *Spool) Remove(seq int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if seq >= s.seq {
		return fmt.Errorf("%w: segment %d", ErrSegmentActive, seq)
	}
	path := filepath.Join(s.dir, segmentName(seq))
	info, err := os.Stat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("stat spool segment %d: %w", seq, err)
	}
	if err := os.Remove(path); err != nil {
		return fmt.Errorf("remove spool segment %d: %w", seq, err)
	}
	s.totalBytes.Add(-info.Size())
	if s.totalBytes.Load() < 0 {
		s.totalBytes.Store(0)
	}
	return nil
}

func (s *Spool) syncLoop() {
	defer s.wg.Done()
	ticker := time.NewTicker(spoolSyncInterval)
	defer ticker.Stop()
	for {
		select {
		case <-s.stopCh:
			return
		case <-ticker.C:
			s.mu.Lock()
			if !s.closed && s.dirty && s.file != nil {
				if err := s.file.Sync(); err == nil {
					s.dirty = false
				}
			}
			s.mu.Unlock()
		}
	}
}

func (s *Spool) rotateLocked() error {
	if s.writer != nil {
		if err := s.writer.Flush(); err != nil {
			return fmt.Errorf("flush before spool rotation: %w", err)
		}
	}
	next := s.seq + 1
	f, err := os.OpenFile(filepath.Join(s.dir, segmentName(next)), os.O_RDWR|os.O_APPEND|os.O_CREATE, 0o640)
	if err != nil {
		return fmt.Errorf("create spool segment %d: %w", next, err)
	}
	old := s.file
	s.file = f
	s.seq = next
	s.size = 0
	s.writer = bufio.NewWriterSize(f, spoolBufferSize)
	s.dirty = false
	if old != nil {
		if err := old.Close(); err != nil {
			return fmt.Errorf("close previous spool segment: %w", err)
		}
	}
	return nil
}

func (s *Spool) recomputeTotalLocked() error {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return fmt.Errorf("read spool directory: %w", err)
	}
	var total int64
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if _, ok := parseSegmentName(entry.Name()); !ok {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return fmt.Errorf("stat spool entry %s: %w", entry.Name(), err)
		}
		total += info.Size()
	}
	s.totalBytes.Store(total)
	return nil
}

// recoverTornTail truncates a trailing partial line so appends resume on a line boundary.
func recoverTornTail(f *os.File) (int64, error) {
	info, err := f.Stat()
	if err != nil {
		return 0, err
	}
	size := info.Size()
	if size == 0 {
		return 0, nil
	}

	buf := make([]byte, spoolBufferSize)
	if _, err := f.ReadAt(buf[:1], size-1); err != nil {
		return 0, err
	}
	if buf[0] == '\n' {
		return size, nil
	}

	truncateTo := int64(0)
	pos := size
	for pos > 0 {
		n := int64(len(buf))
		if n > pos {
			n = pos
		}
		start := pos - n
		read, err := f.ReadAt(buf[:n], start)
		if err != nil && !errors.Is(err, io.EOF) {
			return 0, err
		}
		if idx := bytes.LastIndexByte(buf[:read], '\n'); idx >= 0 {
			truncateTo = start + int64(idx) + 1
			break
		}
		pos = start
	}
	if truncateTo != size {
		if err := f.Truncate(truncateTo); err != nil {
			return 0, err
		}
	}
	return truncateTo, nil
}

// SegmentReader reads complete lines from one spool segment up to the last newline
// present when the reader was opened. It is not safe for concurrent use.
type SegmentReader struct {
	file  *os.File
	buf   []byte
	pos   int
	end   int
	off   int64 // absolute file offset of the next unread byte
	limit int64
}

// OpenReader opens a line reader for segment seq starting at the given byte offset.
// Bytes after the last complete newline are never returned.
func (s *Spool) OpenReader(seq, offset int64) (*SegmentReader, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	f, err := os.Open(filepath.Join(s.dir, segmentName(seq)))
	if err != nil {
		return nil, fmt.Errorf("open spool segment %d for reading: %w", seq, err)
	}
	buf := make([]byte, spoolBufferSize)
	limit, err := completeLimit(f, buf)
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("scan spool segment %d: %w", seq, err)
	}
	if offset < 0 {
		offset = 0
	}
	return &SegmentReader{file: f, buf: buf, off: offset, limit: limit}, nil
}

// ReadLine returns the next complete line without its trailing newline.
// The returned slice is valid until the next call to ReadLine or Close.
func (r *SegmentReader) ReadLine() ([]byte, error) {
	for {
		if r.pos < r.end {
			if i := bytes.IndexByte(r.buf[r.pos:r.end], '\n'); i >= 0 {
				line := r.buf[r.pos : r.pos+i]
				r.pos += i + 1
				r.off += int64(i + 1)
				return line, nil
			}
		}
		if r.pos > 0 {
			copy(r.buf, r.buf[r.pos:r.end])
			r.end -= r.pos
			r.pos = 0
		}
		readPos := r.off + int64(r.end)
		if readPos >= r.limit {
			return nil, io.EOF
		}
		if r.end == len(r.buf) {
			return nil, ErrLineTooLong
		}
		want := int64(len(r.buf) - r.end)
		if remaining := r.limit - readPos; want > remaining {
			want = remaining
		}
		n, err := r.file.ReadAt(r.buf[r.end:r.end+int(want)], readPos)
		r.end += n
		if n > 0 {
			continue
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, err
		}
		return nil, io.EOF
	}
}

// Offset returns the absolute byte offset just past the last returned line.
func (r *SegmentReader) Offset() int64 {
	return r.off
}

// Close releases the reader's file handle.
func (r *SegmentReader) Close() error {
	if r.file == nil {
		return nil
	}
	err := r.file.Close()
	r.file = nil
	return err
}

// completeLimit returns the exclusive offset after the last newline in f, reusing buf.
func completeLimit(f *os.File, buf []byte) (int64, error) {
	info, err := f.Stat()
	if err != nil {
		return 0, err
	}
	size := info.Size()
	if size == 0 {
		return 0, nil
	}
	if _, err := f.ReadAt(buf[:1], size-1); err != nil {
		return 0, err
	}
	if buf[0] == '\n' {
		return size, nil
	}

	pos := size
	for pos > 0 {
		n := int64(len(buf))
		if n > pos {
			n = pos
		}
		start := pos - n
		read, err := f.ReadAt(buf[:n], start)
		if err != nil && !errors.Is(err, io.EOF) {
			return 0, err
		}
		if idx := bytes.LastIndexByte(buf[:read], '\n'); idx >= 0 {
			return start + int64(idx) + 1, nil
		}
		pos = start
	}
	return 0, nil
}

func segmentName(seq int64) string {
	return fmt.Sprintf("%s%06d%s", spoolFilePrefix, seq, spoolFileSuffix)
}

func parseSegmentName(name string) (int64, bool) {
	if !strings.HasPrefix(name, spoolFilePrefix) || !strings.HasSuffix(name, spoolFileSuffix) {
		return 0, false
	}
	mid := name[len(spoolFilePrefix) : len(name)-len(spoolFileSuffix)]
	if mid == "" {
		return 0, false
	}
	seq, err := strconv.ParseInt(mid, 10, 64)
	if err != nil || seq <= 0 {
		return 0, false
	}
	return seq, true
}
