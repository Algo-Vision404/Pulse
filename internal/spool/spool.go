package spool

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/kop/pulse/internal/collector"
	"github.com/kop/pulse/internal/telemetry"
)

const (
	defaultMaxBytes        = int64(100 * 1024 * 1024) // 100 MiB
	defaultSegmentMaxBytes = int64(4 * 1024 * 1024)   // 4 MiB

	segmentPrefix = "seg-"
	segmentSuffix = ".wal"
	ackFileName   = "ack.state"
	ackMagic      = "ACK\x01"
	ackStateSize  = 24
)

var (
	// ErrSpoolClosed is returned when operations are attempted on a closed DiskSpool.
	ErrSpoolClosed = errors.New("disk spool is closed")
	// ErrBatchTooLarge is returned when a single sample batch exceeds the entire configured spool limit.
	ErrBatchTooLarge = errors.New("sample batch exceeds maximum spool size")
)

// Batch represents an unacknowledged group of samples read from a specific segment offset.
type Batch struct {
	SegmentID  uint64
	Offset     int64
	NextOffset int64
	Samples    []collector.Sample
}

// Options configures DiskSpool storage and durability behavior.
type Options struct {
	Dir             string
	MaxBytes        int64
	SegmentMaxBytes int64
	DisableSync     bool
	Metrics         *telemetry.Metrics
	Logger          *slog.Logger
}

type segmentMeta struct {
	id   uint64
	path string
	size int64
}

// DiskSpool is a durable, segmented write-ahead queue for metric sample batches.
// It persists batches to disk before delivery, replays oldest batches first,
// recovers safely from torn/corrupt writes, and enforces configurable disk limits
// by dropping the oldest segments.
type DiskSpool struct {
	mu              sync.Mutex
	dir             string
	maxBytes        int64
	segmentMaxBytes int64
	disableSync     bool
	metrics         *telemetry.Metrics
	logger          *slog.Logger

	segments   []segmentMeta
	activeFile *os.File
	nextSegID  uint64
	totalBytes int64

	readSegID  uint64
	readOffset int64

	notifyCh chan struct{}
	closed   bool
}

// Open initializes or recovers a DiskSpool in opts.Dir.
func Open(opts Options) (*DiskSpool, error) {
	if strings.TrimSpace(opts.Dir) == "" {
		return nil, fmt.Errorf("spool directory is required")
	}
	maxBytes := opts.MaxBytes
	if maxBytes <= 0 {
		maxBytes = defaultMaxBytes
	}
	segMax := opts.SegmentMaxBytes
	if segMax <= 0 {
		segMax = min(defaultSegmentMaxBytes, max(maxBytes/4, 64*1024))
	}

	if err := os.MkdirAll(opts.Dir, 0o750); err != nil {
		return nil, fmt.Errorf("create spool directory %q: %w", opts.Dir, err)
	}

	s := &DiskSpool{
		dir:             opts.Dir,
		maxBytes:        maxBytes,
		segmentMaxBytes: segMax,
		disableSync:     opts.DisableSync,
		metrics:         opts.Metrics,
		logger:          opts.Logger,
		notifyCh:        make(chan struct{}),
	}

	if err := s.recover(); err != nil {
		return nil, err
	}
	if s.metrics != nil {
		s.metrics.SpoolMaxBytes.Set(float64(s.maxBytes))
	}
	return s, nil
}

func (s *DiskSpool) recover() error {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return fmt.Errorf("read spool dir: %w", err)
	}

	var segs []segmentMeta
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		id, ok := parseSegmentFilename(name)
		if !ok {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return fmt.Errorf("stat segment %q: %w", name, err)
		}
		segs = append(segs, segmentMeta{
			id:   id,
			path: filepath.Join(s.dir, name),
			size: info.Size(),
		})
	}

	sort.Slice(segs, func(i, j int) bool {
		return segs[i].id < segs[j].id
	})

	ackSegID, ackOffset, ackOK := s.loadAckState()

	if len(segs) == 0 {
		firstID := uint64(1)
		if ackOK && ackSegID > 0 {
			firstID = ackSegID
		}
		firstPath := s.segmentPath(firstID)
		f, err := os.OpenFile(firstPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o640)
		if err != nil {
			return fmt.Errorf("create initial segment: %w", err)
		}
		s.segments = []segmentMeta{{id: firstID, path: firstPath, size: 0}}
		s.activeFile = f
		s.nextSegID = firstID + 1
		s.readSegID = firstID
		s.readOffset = 0
		s.updateSpoolBytesMetricLocked()
		return nil
	}

	// Recover and truncate any interrupted tail write on existing segments.
	for i := range segs {
		validSize, err := s.recoverSegmentTail(segs[i].path)
		if err != nil {
			return fmt.Errorf("recover segment %s: %w", segs[i].path, err)
		}
		segs[i].size = validSize
		s.totalBytes += validSize
	}

	s.segments = segs
	lastSeg := segs[len(segs)-1]
	s.nextSegID = lastSeg.id + 1

	// Resolve read cursor against recovered segments and ack.state.
	if !ackOK || ackSegID < segs[0].id {
		s.readSegID = segs[0].id
		s.readOffset = 0
	} else if ackSegID > lastSeg.id {
		// Crash occurred after deleting the last sealed segment before creating the next segment.
		newPath := s.segmentPath(ackSegID)
		f, err := os.OpenFile(newPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o640)
		if err != nil {
			return fmt.Errorf("recreate segment %d after ack: %w", ackSegID, err)
		}
		s.segments = append(s.segments, segmentMeta{id: ackSegID, path: newPath, size: 0})
		s.activeFile = f
		s.nextSegID = ackSegID + 1
		s.readSegID = ackSegID
		s.readOffset = 0
		s.updateSpoolBytesMetricLocked()
		return nil
	} else {
		s.readSegID = ackSegID
		segIdx := s.findSegmentIndexLocked(ackSegID)
		if segIdx < 0 || ackOffset < 0 || ackOffset > s.segments[segIdx].size {
			s.readOffset = 0
		} else {
			s.readOffset = ackOffset
		}
	}

	// Clean up any sealed segments strictly older than readSegID or already fully acked.
	for len(s.segments) > 1 && (s.segments[0].id < s.readSegID || (s.segments[0].id == s.readSegID && s.readOffset >= s.segments[0].size)) {
		if err := s.dropFrontSegmentAsAckedLocked(); err != nil {
			return err
		}
	}

	lastIdx := len(s.segments) - 1
	f, err := os.OpenFile(s.segments[lastIdx].path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o640)
	if err != nil {
		return fmt.Errorf("open active segment %s: %w", s.segments[lastIdx].path, err)
	}
	s.activeFile = f
	s.updateSpoolBytesMetricLocked()
	return nil
}

// recoverSegmentTail scans a segment from byte 0. If an incomplete/interrupted tail write
// exists at EOF, it truncates the file back to the end of the last intact frame boundary.
// Intact frames with mid-segment corruption are preserved so ReadNext can skip only the
// corrupt record and recover subsequent intact records.
func (s *DiskSpool) recoverSegmentTail(path string) (int64, error) {
	f, err := os.OpenFile(path, os.O_RDWR, 0o640)
	if err != nil {
		return 0, err
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return 0, err
	}
	fileSize := info.Size()

	var offset int64
	hdr := make([]byte, recordHeaderSize)

	for offset < fileSize {
		n, err := f.ReadAt(hdr, offset)
		if err != nil && !errors.Is(err, io.EOF) {
			return 0, err
		}
		if n < recordHeaderSize {
			// Partial header at tail of file from interrupted write -> truncate.
			if err := s.truncateAndLog(f, path, offset, fileSize, "partial record header at tail"); err != nil {
				return 0, err
			}
			return offset, nil
		}

		parsed, hdrErr := parseRecordHeader(hdr)
		if hdrErr != nil {
			// Scan forward to see if another valid frame header exists later in the segment.
			nextMagic := s.findNextValidHeaderOffset(f, offset+1, fileSize)
			if nextMagic < 0 {
				if err := s.truncateAndLog(f, path, offset, fileSize, "corrupt tail record"); err != nil {
					return 0, err
				}
				return offset, nil
			}
			offset = nextMagic
			continue
		}

		recordEnd := offset + int64(recordHeaderSize) + int64(parsed.payloadLen)
		if recordEnd > fileSize {
			// Partial payload at tail of file from interrupted write -> truncate.
			if err := s.truncateAndLog(f, path, offset, fileSize, "partial record payload at tail"); err != nil {
				return 0, err
			}
			return offset, nil
		}

		offset = recordEnd
	}

	return fileSize, nil
}

func (s *DiskSpool) truncateAndLog(f *os.File, path string, newSize, oldSize int64, reason string) error {
	if err := f.Truncate(newSize); err != nil {
		return err
	}
	if !s.disableSync {
		if err := f.Sync(); err != nil {
			return err
		}
	}
	if s.logger != nil {
		s.logger.Warn("truncated interrupted spool tail",
			slog.String("segment", filepath.Base(path)),
			slog.Int64("old_bytes", oldSize),
			slog.Int64("new_bytes", newSize),
			slog.String("reason", reason),
		)
	}
	return nil
}

func (s *DiskSpool) findNextValidHeaderOffset(f *os.File, start, fileSize int64) int64 {
	const chunkSize = 4096
	buf := make([]byte, chunkSize+recordHeaderSize)
	pos := start

	for pos < fileSize {
		toRead := min(int64(len(buf)), fileSize-pos)
		n, err := f.ReadAt(buf[:toRead], pos)
		if n < recordHeaderSize {
			return -1
		}
		searchLimit := n - recordHeaderSize + 1
		slice := buf[:n]
		idx := 0
		for idx < searchLimit {
			rel := bytes.Index(slice[idx:searchLimit], []byte(recordMagic))
			if rel < 0 {
				break
			}
			candPos := idx + rel
			if _, hdrErr := parseRecordHeader(slice[candPos : candPos+recordHeaderSize]); hdrErr == nil {
				return pos + int64(candPos)
			}
			idx = candPos + 1
		}
		if err != nil && errors.Is(err, io.EOF) {
			return -1
		}
		pos += int64(chunkSize)
	}
	return -1
}

// Append durably writes a batch of samples to the spool before returning.
// If the configured disk limit would be exceeded, the oldest segments are evicted first.
func (s *DiskSpool) Append(samples []collector.Sample) error {
	if len(samples) == 0 {
		return nil
	}

	payload, err := encodeSamples(samples)
	if err != nil {
		return fmt.Errorf("encode spool batch: %w", err)
	}
	frame := buildRecordFrame(len(samples), payload)
	frameSize := int64(len(frame))

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return ErrSpoolClosed
	}

	if frameSize > s.maxBytes {
		s.recordDroppedLocked(len(samples))
		return fmt.Errorf("%w: batch size %d > max spool bytes %d", ErrBatchTooLarge, frameSize, s.maxBytes)
	}

	if err := s.enforceLimitLocked(frameSize); err != nil {
		return err
	}

	activeIdx := len(s.segments) - 1
	if s.segments[activeIdx].size > 0 && s.segments[activeIdx].size+frameSize > s.segmentMaxBytes {
		if err := s.rotateLocked(); err != nil {
			return err
		}
		activeIdx = len(s.segments) - 1
	}

	preWriteSize := s.segments[activeIdx].size
	if err := writeAll(s.activeFile, frame); err != nil {
		// Roll back partial write so the segment remains aligned at record boundaries.
		_ = s.activeFile.Truncate(preWriteSize)
		return fmt.Errorf("write spool record: %w", err)
	}
	if !s.disableSync {
		if err := s.activeFile.Sync(); err != nil {
			return fmt.Errorf("sync spool segment: %w", err)
		}
	}

	s.segments[activeIdx].size += frameSize
	s.totalBytes += frameSize
	s.updateSpoolBytesMetricLocked()
	if s.metrics != nil {
		s.metrics.SamplesPersisted.Add(float64(len(samples)))
	}

	s.signalNotifyLocked()
	return nil
}

// ReadNext returns the oldest unacknowledged batch from the spool, blocking until data is
// available or ctx is cancelled. It does not remove or advance the ack cursor; callers must
// invoke Ack after successful downstream delivery.
func (s *DiskSpool) ReadNext(ctx context.Context) (Batch, error) {
	for {
		if err := ctx.Err(); err != nil {
			return Batch{}, err
		}

		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return Batch{}, ErrSpoolClosed
		}

		batch, hasData, err := s.readNextLocked()
		if err != nil {
			s.mu.Unlock()
			return Batch{}, err
		}
		if hasData {
			s.mu.Unlock()
			return batch, nil
		}

		ch := s.notifyCh
		s.mu.Unlock()

		select {
		case <-ctx.Done():
			return Batch{}, ctx.Err()
		case <-ch:
		}
	}
}

func (s *DiskSpool) readNextLocked() (Batch, bool, error) {
	for {
		segIdx := s.findSegmentIndexLocked(s.readSegID)
		if segIdx < 0 {
			if len(s.segments) == 0 {
				return Batch{}, false, nil
			}
			s.readSegID = s.segments[0].id
			s.readOffset = 0
			segIdx = 0
		}

		seg := s.segments[segIdx]
		if s.readOffset >= seg.size {
			if segIdx < len(s.segments)-1 {
				// All records in this sealed segment have been read/acked -> reclaim segment.
				if err := s.dropFrontSegmentAsAckedLocked(); err != nil {
					return Batch{}, false, err
				}
				continue
			}
			return Batch{}, false, nil
		}

		f, err := os.Open(seg.path)
		if err != nil {
			return Batch{}, false, fmt.Errorf("open segment %s for read: %w", seg.path, err)
		}

		batch, advanced, ok, readErr := s.readRecordFromFile(f, seg)
		_ = f.Close()
		if readErr != nil {
			return Batch{}, false, readErr
		}
		if advanced {
			// Skipped corrupt bytes; persist updated read cursor so we don't spin on corruption.
			_ = s.saveAckStateLocked()
			continue
		}
		if !ok {
			return Batch{}, false, nil
		}
		return batch, true, nil
	}
}

func (s *DiskSpool) readRecordFromFile(f *os.File, seg segmentMeta) (Batch, bool, bool, error) {
	offset := s.readOffset
	if offset+recordHeaderSize > seg.size {
		// Defensive guard against unexpected truncation.
		s.readOffset = seg.size
		return Batch{}, true, false, nil
	}

	hdr := make([]byte, recordHeaderSize)
	if _, err := io.ReadFull(io.NewSectionReader(f, offset, recordHeaderSize), hdr); err != nil {
		return Batch{}, false, false, fmt.Errorf("read header at %s:%d: %w", seg.path, offset, err)
	}

	parsed, err := parseRecordHeader(hdr)
	if err != nil {
		nextPos := s.findNextValidHeaderOffset(f, offset+1, seg.size)
		if nextPos < 0 {
			s.readOffset = seg.size
		} else {
			s.readOffset = nextPos
		}
		if s.logger != nil {
			s.logger.Error("skipping corrupt spool record header",
				slog.String("segment", filepath.Base(seg.path)),
				slog.Int64("offset", offset),
				slog.Int64("next_offset", s.readOffset),
				slog.Any("error", err),
			)
		}
		return Batch{}, true, false, nil
	}

	payloadLen := int64(parsed.payloadLen)
	nextOffset := offset + recordHeaderSize + payloadLen
	if nextOffset > seg.size {
		s.readOffset = seg.size
		return Batch{}, true, false, nil
	}

	payload := make([]byte, payloadLen)
	if _, err := io.ReadFull(io.NewSectionReader(f, offset+recordHeaderSize, payloadLen), payload); err != nil {
		return Batch{}, false, false, fmt.Errorf("read payload at %s:%d: %w", seg.path, offset, err)
	}

	gotCRC := crc32.Checksum(payload, crc32cTable)
	if gotCRC != parsed.payloadCRC {
		s.recordDroppedLocked(int(parsed.sampleCount))
		s.readOffset = nextOffset
		if s.logger != nil {
			s.logger.Error("skipping spool record with payload checksum mismatch",
				slog.String("segment", filepath.Base(seg.path)),
				slog.Int64("offset", offset),
				slog.Uint64("dropped_samples", uint64(parsed.sampleCount)),
			)
		}
		return Batch{}, true, false, nil
	}

	samples, err := decodeSamples(payload)
	if err != nil {
		s.recordDroppedLocked(int(parsed.sampleCount))
		s.readOffset = nextOffset
		if s.logger != nil {
			s.logger.Error("skipping spool record with corrupt sample payload",
				slog.String("segment", filepath.Base(seg.path)),
				slog.Int64("offset", offset),
				slog.Any("error", err),
			)
		}
		return Batch{}, true, false, nil
	}

	return Batch{
		SegmentID:  seg.id,
		Offset:     offset,
		NextOffset: nextOffset,
		Samples:    samples,
	}, false, true, nil
}

// Ack marks a previously read Batch as durably delivered and deletes sealed segments
// once all of their records are acknowledged.
func (s *DiskSpool) Ack(batch Batch) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return ErrSpoolClosed
	}

	// Ignore stale/duplicate acks if the segment was already evicted or acked.
	if batch.SegmentID < s.readSegID || (batch.SegmentID == s.readSegID && batch.NextOffset <= s.readOffset) {
		return nil
	}

	s.readSegID = batch.SegmentID
	s.readOffset = batch.NextOffset

	for len(s.segments) > 1 && s.segments[0].id == s.readSegID && s.readOffset >= s.segments[0].size {
		if err := s.dropFrontSegmentAsAckedLocked(); err != nil {
			return err
		}
	}

	return s.saveAckStateLocked()
}

// Close flushes and closes the active segment file.
func (s *DiskSpool) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil
	}
	s.closed = true
	s.signalNotifyLocked()

	var closeErr error
	if s.activeFile != nil {
		if !s.disableSync {
			if err := s.activeFile.Sync(); err != nil {
				closeErr = err
			}
		}
		if err := s.activeFile.Close(); err != nil && closeErr == nil {
			closeErr = err
		}
		s.activeFile = nil
	}
	return closeErr
}

// TotalBytes returns the current disk space occupied by spool segments.
func (s *DiskSpool) TotalBytes() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.totalBytes
}

func (s *DiskSpool) enforceLimitLocked(incomingBytes int64) error {
	for s.totalBytes+incomingBytes > s.maxBytes {
		if len(s.segments) <= 1 {
			if s.segments[0].size == 0 {
				return fmt.Errorf("%w: incoming %d bytes exceeds limit %d", ErrBatchTooLarge, incomingBytes, s.maxBytes)
			}
			// Rotate the sole active segment so the older data can be dropped as a sealed segment.
			if err := s.rotateLocked(); err != nil {
				return err
			}
		}

		oldest := s.segments[0]
		startOffset := int64(0)
		if oldest.id == s.readSegID {
			startOffset = s.readOffset
		}
		dropped := s.countSamplesFromOffset(oldest.path, startOffset, oldest.size)

		if err := os.Remove(oldest.path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("evict oldest segment %s: %w", oldest.path, err)
		}

		s.totalBytes -= oldest.size
		if s.totalBytes < 0 {
			s.totalBytes = 0
		}
		s.segments = s.segments[1:]

		if s.readSegID <= oldest.id {
			s.readSegID = s.segments[0].id
			s.readOffset = 0
			if err := s.saveAckStateLocked(); err != nil {
				return err
			}
		}

		s.recordDroppedLocked(dropped)
		s.updateSpoolBytesMetricLocked()

		if s.logger != nil {
			s.logger.Warn("evicted oldest spool segment due to disk limit",
				slog.String("segment", filepath.Base(oldest.path)),
				slog.Int64("freed_bytes", oldest.size),
				slog.Int("dropped_samples", dropped),
				slog.Int64("spool_bytes", s.totalBytes),
				slog.Int64("max_bytes", s.maxBytes),
			)
		}
	}
	return nil
}

func (s *DiskSpool) dropFrontSegmentAsAckedLocked() error {
	if len(s.segments) <= 1 {
		return nil
	}
	front := s.segments[0]
	if err := os.Remove(front.path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("delete acknowledged segment %s: %w", front.path, err)
	}
	s.totalBytes -= front.size
	if s.totalBytes < 0 {
		s.totalBytes = 0
	}
	s.segments = s.segments[1:]
	s.readSegID = s.segments[0].id
	s.readOffset = 0
	s.updateSpoolBytesMetricLocked()
	return s.saveAckStateLocked()
}

func (s *DiskSpool) rotateLocked() error {
	if s.activeFile != nil {
		if !s.disableSync {
			if err := s.activeFile.Sync(); err != nil {
				return fmt.Errorf("sync rotating segment: %w", err)
			}
		}
		if err := s.activeFile.Close(); err != nil {
			return fmt.Errorf("close rotating segment: %w", err)
		}
		s.activeFile = nil
	}

	newID := s.nextSegID
	s.nextSegID++
	newPath := s.segmentPath(newID)
	f, err := os.OpenFile(newPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o640)
	if err != nil {
		return fmt.Errorf("create rotated segment %s: %w", newPath, err)
	}
	s.activeFile = f
	s.segments = append(s.segments, segmentMeta{
		id:   newID,
		path: newPath,
		size: 0,
	})
	return nil
}

func (s *DiskSpool) countSamplesFromOffset(path string, startOffset, size int64) int {
	if startOffset >= size {
		return 0
	}
	f, err := os.Open(path)
	if err != nil {
		return 0
	}
	defer f.Close()

	total := 0
	pos := startOffset
	hdr := make([]byte, recordHeaderSize)
	for pos+recordHeaderSize <= size {
		if _, err := io.ReadFull(io.NewSectionReader(f, pos, recordHeaderSize), hdr); err != nil {
			break
		}
		parsed, err := parseRecordHeader(hdr)
		if err != nil {
			break
		}
		next := pos + recordHeaderSize + int64(parsed.payloadLen)
		if next > size {
			break
		}
		total += int(parsed.sampleCount)
		pos = next
	}
	return total
}

func (s *DiskSpool) saveAckStateLocked() error {
	buf := make([]byte, ackStateSize)
	copy(buf[0:4], ackMagic)
	binary.BigEndian.PutUint64(buf[4:12], s.readSegID)
	binary.BigEndian.PutUint64(buf[12:20], uint64(s.readOffset))
	crc := crc32.Checksum(buf[0:20], crc32cTable)
	binary.BigEndian.PutUint32(buf[20:24], crc)

	tmpPath := filepath.Join(s.dir, ackFileName+".tmp")
	finalPath := filepath.Join(s.dir, ackFileName)

	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o640)
	if err != nil {
		return fmt.Errorf("open temp ack state: %w", err)
	}
	if err := writeAll(f, buf); err != nil {
		_ = f.Close()
		return fmt.Errorf("write temp ack state: %w", err)
	}
	if !s.disableSync {
		if err := f.Sync(); err != nil {
			_ = f.Close()
			return fmt.Errorf("sync temp ack state: %w", err)
		}
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close temp ack state: %w", err)
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		return fmt.Errorf("rename ack state: %w", err)
	}
	return nil
}

func (s *DiskSpool) loadAckState() (uint64, int64, bool) {
	finalPath := filepath.Join(s.dir, ackFileName)
	data, err := os.ReadFile(finalPath)
	if err != nil {
		return 0, 0, false
	}
	if len(data) != ackStateSize || string(data[0:4]) != ackMagic {
		if s.logger != nil {
			s.logger.Warn("ignoring corrupt ack.state file; replaying from oldest segment")
		}
		return 0, 0, false
	}
	wantCRC := binary.BigEndian.Uint32(data[20:24])
	gotCRC := crc32.Checksum(data[0:20], crc32cTable)
	if wantCRC != gotCRC {
		if s.logger != nil {
			s.logger.Warn("ignoring ack.state with CRC mismatch; replaying from oldest segment")
		}
		return 0, 0, false
	}
	segID := binary.BigEndian.Uint64(data[4:12])
	offset := int64(binary.BigEndian.Uint64(data[12:20]))
	return segID, offset, true
}

func (s *DiskSpool) findSegmentIndexLocked(id uint64) int {
	for i, seg := range s.segments {
		if seg.id == id {
			return i
		}
	}
	return -1
}

func (s *DiskSpool) segmentPath(id uint64) string {
	return filepath.Join(s.dir, fmt.Sprintf("%s%016d%s", segmentPrefix, id, segmentSuffix))
}

func (s *DiskSpool) signalNotifyLocked() {
	close(s.notifyCh)
	s.notifyCh = make(chan struct{})
}

func (s *DiskSpool) updateSpoolBytesMetricLocked() {
	if s.metrics != nil {
		s.metrics.SpoolBytes.Set(float64(s.totalBytes))
	}
}

func (s *DiskSpool) recordDroppedLocked(n int) {
	if s.metrics != nil && n > 0 {
		s.metrics.SamplesDropped.Add(float64(n))
	}
}

func parseSegmentFilename(name string) (uint64, bool) {
	if !strings.HasPrefix(name, segmentPrefix) || !strings.HasSuffix(name, segmentSuffix) {
		return 0, false
	}
	numStr := strings.TrimSuffix(strings.TrimPrefix(name, segmentPrefix), segmentSuffix)
	if len(numStr) == 0 {
		return 0, false
	}
	id, err := strconv.ParseUint(numStr, 10, 64)
	if err != nil || id == 0 {
		return 0, false
	}
	return id, true
}

func writeAll(w io.Writer, data []byte) error {
	written := 0
	for written < len(data) {
		n, err := w.Write(data[written:])
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		written += n
	}
	return nil
}
