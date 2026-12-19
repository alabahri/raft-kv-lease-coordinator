package wal

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestWALAppendReplayAndTornTailRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.wal")
	w, err := Open(path, false)
	if err != nil {
		t.Fatal(err)
	}

	for i := uint64(1); i <= 5; i++ {
		if err := w.Append(Record{Index: i, Term: 1, Data: []byte("cmd-payload")}); err != nil {
			t.Fatal(err)
		}
	}
	validSize := w.Size()
	_ = w.Close()

	// Append partial torn bytes to simulate power loss mid-write.
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.Write([]byte{0x00, 0x00, 0x00, 0x20, 0xde, 0xad, 0xbe, 0xef})
	_ = f.Close()

	w2, err := Open(path, false)
	if err != nil {
		t.Fatal(err)
	}
	defer w2.Close()

	recs, err := w2.Replay()
	if !errors.Is(err, ErrCorruptTail) {
		t.Fatalf("expected ErrCorruptTail, got %v", err)
	}
	if len(recs) != 5 {
		t.Fatalf("expected 5 intact records after recovery, got %d", len(recs))
	}
	if w2.Size() != validSize {
		t.Fatalf("expected WAL truncated to %d bytes, got %d", validSize, w2.Size())
	}
}

func TestWALBitFlipDetectionAndCompaction(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bitflip.wal")
	w, err := Open(path, false)
	if err != nil {
		t.Fatal(err)
	}
	for i := uint64(1); i <= 3; i++ {
		_ = w.Append(Record{Index: i, Term: 2, Data: []byte("entry")})
	}
	_ = w.Close()

	raw, _ := os.ReadFile(path)
	raw[len(raw)-1] ^= 0xFF // Flip last bit in record 3 payload
	_ = os.WriteFile(path, raw, 0o600)

	w2, _ := Open(path, false)
	defer w2.Close()
	recs, err := w2.Replay()
	if !errors.Is(err, ErrCorruptTail) {
		t.Fatalf("expected ErrCorruptTail on bit flip, got %v", err)
	}
	if len(recs) != 2 {
		t.Fatalf("expected 2 valid records before corrupt entry, got %d", len(recs))
	}
	if err := w2.CompactSnapshot(recs[1:]); err != nil {
		t.Fatal(err)
	}
	after, err := w2.Replay()
	if err != nil || len(after) != 1 || after[0].Index != 2 {
		t.Fatalf("unexpected records after compaction: %+v err=%v", after, err)
	}
}

func BenchmarkWALAppend(b *testing.B) {
	path := filepath.Join(b.TempDir(), "bench.wal")
	w, err := Open(path, false)
	if err != nil {
		b.Fatal(err)
	}
	defer w.Close()
	payload := []byte(`{"op":"put","key":"leader","value":"node-1"}`)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = w.Append(Record{Index: uint64(i + 1), Term: 1, Data: payload})
	}
}
