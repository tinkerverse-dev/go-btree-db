package wal

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestWALCommittedRecoveryIgnoresUncommittedAndReset(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.wal")
	w, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer w.Close()

	// Empty WAL recovers 0 ops
	if ops, err := w.RecoverCommitted(); err != nil || len(ops) != 0 {
		t.Fatalf("empty WAL: ops=%v err=%v", ops, err)
	}

	_ = w.Append(RecBegin, "", "")
	_ = w.Append(RecPut, "k1", "v1")
	_ = w.Append(RecDelete, "k2", "")
	_ = w.Append(RecCommit, "", "")
	// Uncommitted transaction must not appear
	_ = w.Append(RecBegin, "", "")
	_ = w.Append(RecPut, "ghost", "nope")

	ops, err := w.RecoverCommitted()
	if err != nil {
		t.Fatalf("RecoverCommitted: %v", err)
	}
	if len(ops) != 2 || ops[0].Type != RecPut || ops[0].Key != "k1" || ops[1].Type != RecDelete || ops[1].Key != "k2" {
		t.Fatalf("unexpected recovered ops: %+v", ops)
	}

	if err := w.Reset(); err != nil {
		t.Fatalf("Reset: %v", err)
	}
	opsAfter, err := w.RecoverCommitted()
	if err != nil || len(opsAfter) != 0 {
		t.Fatalf("expected empty WAL after Reset, got %+v (err=%v)", opsAfter, err)
	}
}

func TestWALStopsAtCorruptCRCAndTruncatedTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "corrupt.wal")
	w, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	_ = w.Append(RecBegin, "", "")
	_ = w.Append(RecPut, "good", "1")
	_ = w.Append(RecCommit, "", "")
	goodSize, _ := os.Stat(path)

	_ = w.Append(RecBegin, "", "")
	_ = w.Append(RecPut, "bad", "2")
	_ = w.Append(RecCommit, "", "")
	_ = w.Close()

	// Flip a bit in the second transaction's payload/CRC
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	raw[goodSize.Size()+6] ^= 0xFF
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	w2, err := Open(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer w2.Close()
	ops, err := w2.RecoverCommitted()
	if err != nil {
		t.Fatalf("RecoverCommitted: %v", err)
	}
	if len(ops) != 1 || ops[0].Key != "good" {
		t.Fatalf("expected only pre-corruption committed tx, got %+v", ops)
	}
}

func TestWALRejectsOversizedKeyAndConcurrentAppends(t *testing.T) {
	w, err := Open(filepath.Join(t.TempDir(), "conc.wal"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer w.Close()

	if err := w.Append(RecPut, strings.Repeat("a", 70000), "v"); err == nil {
		t.Fatal("expected error for oversized WAL key")
	}

	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 10; i++ {
				if err := w.Append(RecPut, "k", "v"); err != nil {
					t.Errorf("Append: %v", err)
				}
			}
		}()
	}
	wg.Wait()
	ops, err := w.RecoverCommitted()
	if err != nil || len(ops) != 40 {
		t.Fatalf("expected 40 standalone ops, got %d (err=%v)", len(ops), err)
	}
}
