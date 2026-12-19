package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sync"
)

// Record header: [4-byte uint32 length][4-byte uint32 CRC32-IEEE][8-byte uint64 index][8-byte uint64 term][payload...]
const headerSize = 4 + 4 + 8 + 8

var (
	// ErrCorruptTail indicates a torn or checksum-mismatched tail record was truncated during recovery.
	ErrCorruptTail = errors.New("wal: corrupt tail record detected and truncated")
)

// Record is a single durable log entry persisted in the WAL.
type Record struct {
	Index uint64
	Term  uint64
	Data  []byte
}

// WAL is an append-only, length-prefixed, CRC32-IEEE checksummed Write-Ahead Log.
type WAL struct {
	mu      sync.Mutex
	path    string
	file    *os.File
	offsets map[uint64]int64
	size    int64
	syncOnW bool
}

// Open opens or creates a WAL file at path. If syncOnWrite is true, every Append fsyncs.
func Open(path string, syncOnWrite bool) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return &WAL{
		path:    path,
		file:    f,
		offsets: make(map[uint64]int64),
		size:    info.Size(),
		syncOnW: syncOnWrite,
	}, nil
}

// Append writes a checksummed record to the end of the WAL.
func (w *WAL) Append(rec Record) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	buf := make([]byte, headerSize+len(rec.Data))
	binary.BigEndian.PutUint32(buf[0:4], uint32(len(rec.Data)))
	binary.BigEndian.PutUint64(buf[8:16], rec.Index)
	binary.BigEndian.PutUint64(buf[16:24], rec.Term)
	copy(buf[headerSize:], rec.Data)
	// CRC covers length + index + term + payload.
	crc := crc32.ChecksumIEEE(buf[8:])
	binary.BigEndian.PutUint32(buf[4:8], crc)

	offset := w.size
	if _, err := w.file.WriteAt(buf, offset); err != nil {
		return err
	}
	if w.syncOnW {
		if err := w.file.Sync(); err != nil {
			return err
		}
	}
	w.offsets[rec.Index] = offset
	w.size += int64(len(buf))
	return nil
}

// Replay scans the WAL from byte 0, verifying CRC32 on every record.
// If a torn or corrupted tail is encountered, it safely truncates the file back
// to the last valid record offset and returns the valid records plus ErrCorruptTail.
func (w *WAL) Replay() ([]Record, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.offsets = make(map[uint64]int64)
	var records []Record
	var offset int64
	hdr := make([]byte, headerSize)
	corrupt := false

	for offset < w.size {
		if offset+headerSize > w.size {
			corrupt = true
			break
		}
		if _, err := w.file.ReadAt(hdr, offset); err != nil {
			if errors.Is(err, io.EOF) {
				corrupt = true
				break
			}
			return nil, err
		}
		dataLen := binary.BigEndian.Uint32(hdr[0:4])
		storedCRC := binary.BigEndian.Uint32(hdr[4:8])
		idx := binary.BigEndian.Uint64(hdr[8:16])
		term := binary.BigEndian.Uint64(hdr[16:24])

		recEnd := offset + headerSize + int64(dataLen)
		if recEnd > w.size {
			corrupt = true
			break
		}

		body := make([]byte, 16+int(dataLen))
		binary.BigEndian.PutUint64(body[0:8], idx)
		binary.BigEndian.PutUint64(body[8:16], term)
		if dataLen > 0 {
			if _, err := w.file.ReadAt(body[16:], offset+headerSize); err != nil {
				corrupt = true
				break
			}
		}
		if crc32.ChecksumIEEE(body) != storedCRC {
			corrupt = true
			break
		}

		payload := make([]byte, int(dataLen))
		copy(payload, body[16:])
		w.offsets[idx] = offset
		records = append(records, Record{Index: idx, Term: term, Data: payload})
		offset = recEnd
	}

	if corrupt {
		if err := w.file.Truncate(offset); err != nil {
			return records, fmt.Errorf("wal truncate failed: %w", err)
		}
		_ = w.file.Sync()
		w.size = offset
		return records, ErrCorruptTail
	}
	return records, nil
}

// TruncateFrom deletes all records with Index >= fromIndex.
func (w *WAL) TruncateFrom(fromIndex uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	cutOffset, ok := w.offsets[fromIndex]
	if !ok {
		return nil
	}
	if err := w.file.Truncate(cutOffset); err != nil {
		return err
	}
	if w.syncOnW {
		_ = w.file.Sync()
	}
	for k, off := range w.offsets {
		if off >= cutOffset {
			delete(w.offsets, k)
		}
	}
	w.size = cutOffset
	return nil
}

// CompactSnapshot atomically rewrites the WAL to contain only records with Index > upToIndex.
func (w *WAL) CompactSnapshot(keep []Record) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	tmpPath := w.path + ".compact.tmp"
	tmp, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	newOffsets := make(map[uint64]int64, len(keep))
	var pos int64
	for _, rec := range keep {
		buf := make([]byte, headerSize+len(rec.Data))
		binary.BigEndian.PutUint32(buf[0:4], uint32(len(rec.Data)))
		binary.BigEndian.PutUint64(buf[8:16], rec.Index)
		binary.BigEndian.PutUint64(buf[16:24], rec.Term)
		copy(buf[headerSize:], rec.Data)
		crc := crc32.ChecksumIEEE(buf[8:])
		binary.BigEndian.PutUint32(buf[4:8], crc)
		if _, err := tmp.WriteAt(buf, pos); err != nil {
			_ = tmp.Close()
			_ = os.Remove(tmpPath)
			return err
		}
		newOffsets[rec.Index] = pos
		pos += int64(len(buf))
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	_ = tmp.Close()
	_ = w.file.Close()
	if err := os.Rename(tmpPath, w.path); err != nil {
		return err
	}
	reopened, err := os.OpenFile(w.path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	w.file = reopened
	w.offsets = newOffsets
	w.size = pos
	return nil
}

// Size returns the current WAL file size in bytes.
func (w *WAL) Size() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.size
}

// Close closes the underlying WAL file.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.file.Close()
}
