package btree_test

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/tinkerverse-dev/go-btree-db/pkg/btree"
	"github.com/tinkerverse-dev/go-btree-db/pkg/pager"
	"github.com/tinkerverse-dev/go-btree-db/pkg/wal"
)

func TestMultiLevelSplitsPersistenceRangeAndPrefixScan(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")
	db, err := btree.Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	const total = 350
	if err := db.Begin(); err != nil {
		t.Fatalf("Begin: %v", err)
	}
	for i := total - 1; i >= 0; i-- {
		k := fmt.Sprintf("item:%04d", i)
		v := fmt.Sprintf("payload-%d", i*2)
		if err := db.Put(k, v); err != nil {
			t.Fatalf("Put(%s): %v", k, err)
		}
	}
	if err := db.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	if err := db.Verify(); err != nil {
		t.Fatalf("Verify failed after splits: %v", err)
	}
	stats, err := db.Stats()
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	if stats.Pages <= 4 || stats.Height < 2 || stats.KeyCount != total {
		t.Fatalf("unexpected B+Tree stats: %+v", stats)
	}

	// Update existing key & delete one key via standalone auto-commit calls
	if err := db.Put("item:0299", "updated-299"); err != nil {
		t.Fatalf("update Put: %v", err)
	}
	if err := db.Delete("item:0150"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if err := db.Delete("item:does-not-exist"); err != nil {
		t.Fatalf("Delete missing key should succeed: %v", err)
	}
	_ = db.Close()

	db2, err := btree.Open(dbPath)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer func() { _ = db2.Close() }()

	if err := db2.Verify(); err != nil {
		t.Fatalf("Verify after reopen: %v", err)
	}
	if _, ok, _ := db2.Get("item:0150"); ok {
		t.Fatal("expected item:0150 to remain deleted after reopen")
	}
	val, ok, err := db2.Get("item:0299")
	if err != nil || !ok || val != "updated-299" {
		t.Fatalf("unexpected Get(item:0299): val=%q ok=%v err=%v", val, ok, err)
	}

	rows, err := db2.Scan("item:0100", "item:0120", 5)
	if err != nil || len(rows) != 5 {
		t.Fatalf("expected 5 limited scan rows, got %d (err=%v)", len(rows), err)
	}
	if rows[0].Key != "item:0100" || rows[4].Key != "item:0104" {
		t.Fatalf("scan ordering broken: %+v", rows)
	}

	pref, err := db2.PrefixScan("item:001", 0)
	if err != nil || len(pref) != 10 || pref[0].Key != "item:0010" || pref[9].Key != "item:0019" {
		t.Fatalf("unexpected PrefixScan: len=%d err=%v", len(pref), err)
	}
}

func TestTransactionRollbackWALCrashReplayAndErrors(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "tx.db")
	db, err := btree.Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	_ = db.Put("acct:1", "100")

	if err := db.Commit(); err == nil {
		t.Fatal("Commit without Begin must fail")
	}
	if err := db.Rollback(); err == nil {
		t.Fatal("Rollback without Begin must fail")
	}

	if err := db.Begin(); err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if err := db.Begin(); err == nil {
		t.Fatal("nested Begin must fail")
	}
	_ = db.Put("acct:1", "50")
	_ = db.Put("acct:1", "0")
	_ = db.Put("acct:2", "999")
	_ = db.Delete("acct:1")
	if err := db.Rollback(); err != nil {
		t.Fatalf("Rollback: %v", err)
	}

	if v, ok, _ := db.Get("acct:1"); !ok || v != "100" {
		t.Fatalf("rollback failed to restore acct:1, got ok=%v v=%q", ok, v)
	}
	if _, ok, _ := db.Get("acct:2"); ok {
		t.Fatal("rollback failed to undo new key acct:2")
	}

	// Oversized key/value must be rejected before WAL write
	if err := db.Put(strings.Repeat("k", btree.MaxKeySize+1), "v"); err == nil {
		t.Fatal("expected oversized key error")
	}
	if err := db.Put("k", strings.Repeat("v", btree.MaxValueSize+1)); err == nil {
		t.Fatal("expected oversized value error")
	}
	_ = db.Close()

	// Closed DB guards on every public method
	if _, _, err := db.Get("acct:1"); err == nil {
		t.Fatal("Get on closed DB must fail")
	}
	if err := db.Put("a", "b"); err == nil {
		t.Fatal("Put on closed DB must fail")
	}
	if err := db.Delete("a"); err == nil {
		t.Fatal("Delete on closed DB must fail")
	}
	if err := db.Begin(); err == nil {
		t.Fatal("Begin on closed DB must fail")
	}
	if err := db.Commit(); err == nil {
		t.Fatal("Commit on closed DB must fail")
	}
	if err := db.Rollback(); err == nil {
		t.Fatal("Rollback on closed DB must fail")
	}
	if _, err := db.Scan("", "", 0); err == nil {
		t.Fatal("Scan on closed DB must fail")
	}

	// Simulate committed WAL records written before page checkpoint
	w, err := wal.Open(dbPath + ".wal")
	if err != nil {
		t.Fatalf("wal.Open: %v", err)
	}
	_ = w.Append(wal.RecBegin, "", "")
	_ = w.Append(wal.RecPut, "crash:key", "recovered")
	_ = w.Append(wal.RecDelete, "acct:1", "")
	_ = w.Append(wal.RecCommit, "", "")
	_ = w.Append(wal.RecBegin, "", "")
	_ = w.Append(wal.RecPut, "crash:uncommitted", "bad")
	_ = w.Close()

	dbRec, err := btree.Open(dbPath)
	if err != nil {
		t.Fatalf("Open after crash: %v", err)
	}
	defer func() { _ = dbRec.Close() }()

	if v, ok, _ := dbRec.Get("crash:key"); !ok || v != "recovered" {
		t.Fatalf("expected WAL replay of crash:key, got ok=%v v=%q", ok, v)
	}
	if _, ok, _ := dbRec.Get("acct:1"); ok {
		t.Fatal("expected WAL replay of RecDelete for acct:1")
	}
	if _, ok, _ := dbRec.Get("crash:uncommitted"); ok {
		t.Fatal("uncommitted WAL record must not be replayed")
	}
}

func TestCorruptLeafPageDoesNotPanic(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "corrupt.db")
	db, err := btree.Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	_ = db.Put("a", "1")
	_ = db.Close()

	// Corrupt page 1 leaf record header so vlen exceeds PageSize
	raw, err := os.ReadFile(dbPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	page1 := raw[pager.PageSize : 2*pager.PageSize]
	binary.LittleEndian.PutUint16(page1[1:3], 1)     // count = 1
	binary.LittleEndian.PutUint16(page1[9:11], 5000) // klen > PageSize
	if err := os.WriteFile(dbPath, raw, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	db2, err := btree.Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db2.Close()

	if _, _, err := db2.Get("a"); err == nil {
		t.Fatal("expected error decoding corrupted leaf page, not nil")
	}
}

func TestConcurrentReadersAndWriters(t *testing.T) {
	db, err := btree.Open(filepath.Join(t.TempDir(), "conc.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 10; i++ {
				k := fmt.Sprintf("w%d:%02d", id, i)
				if err := db.Put(k, "val"); err != nil {
					t.Errorf("Put(%s): %v", k, err)
				}
				if _, _, err := db.Get(k); err != nil {
					t.Errorf("Get(%s): %v", k, err)
				}
			}
		}(g)
	}
	wg.Wait()
	if err := db.Verify(); err != nil {
		t.Fatalf("Verify after concurrent writes: %v", err)
	}
}

func TestUncommittedCrashAtomicityAndByteBalancedSplits(t *testing.T) {
	// 1. Uncommitted writes must NEVER leak to disk on crash/close without Commit
	crashPath := filepath.Join(t.TempDir(), "crash-atomic.db")
	db, err := btree.Open(crashPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	_ = db.Put("committed", "yes")
	if err := db.Begin(); err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if err := db.Put("uncommitted", "must-not-persist"); err != nil {
		t.Fatalf("tx Put: %v", err)
	}
	if err := db.Delete("committed"); err != nil {
		t.Fatalf("tx Delete: %v", err)
	}
	// Read-your-own-writes inside open transaction
	if v, ok, err := db.Get("uncommitted"); err != nil || !ok || v != "must-not-persist" {
		t.Fatalf("expected uncommitted read inside tx, got ok=%v v=%q err=%v", ok, v, err)
	}
	if _, ok, err := db.Get("committed"); err != nil || ok {
		t.Fatalf("expected committed key hidden by tx delete, got ok=%v err=%v", ok, err)
	}
	// Simulate crash by closing without Commit()
	_ = db.Close()

	db2, err := btree.Open(crashPath)
	if err != nil {
		t.Fatalf("reopen after crash: %v", err)
	}
	defer db2.Close()
	if _, ok, _ := db2.Get("uncommitted"); ok {
		t.Fatal("uncommitted transaction leaked to disk after crash")
	}
	if v, ok, _ := db2.Get("committed"); !ok || v != "yes" {
		t.Fatalf("committed key lost after uncommitted crash: ok=%v v=%q", ok, v)
	}

	// 2. Asymmetric large entries within MaxKeySize/MaxValueSize must split without 4KB overflow
	splitPath := filepath.Join(t.TempDir(), "large-split.db")
	dbs, err := btree.Open(splitPath)
	if err != nil {
		t.Fatalf("Open split db: %v", err)
	}
	defer dbs.Close()
	vB := strings.Repeat("B", btree.MaxValueSize)
	vC := strings.Repeat("C", btree.MaxValueSize)
	if err := dbs.Put("a", "x"); err != nil {
		t.Fatalf("Put a: %v", err)
	}
	if err := dbs.Put("b", vB); err != nil {
		t.Fatalf("Put b: %v", err)
	}
	if err := dbs.Put("c", vC); err != nil {
		t.Fatalf("Put c (byte-balanced leaf split): %v", err)
	}
	if err := dbs.Verify(); err != nil {
		t.Fatalf("Verify after large split: %v", err)
	}
	if got, ok, err := dbs.Get("c"); err != nil || !ok || got != vC {
		t.Fatalf("Get(c) mismatch after large split: ok=%v len=%d err=%v", ok, len(got), err)
	}
}

func TestCorruptInternalNodeDoesNotPanic(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "corrupt-internal.db")
	db, err := btree.Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	// Force at least one internal root node
	_ = db.Begin()
	for i := 0; i < 60; i++ {
		_ = db.Put(fmt.Sprintf("k%03d", i), "payload-data-for-split")
	}
	_ = db.Commit()
	_ = db.Close()

	raw, err := os.ReadFile(dbPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	rootPage := binary.LittleEndian.Uint32(raw[4:8])
	page := raw[int(rootPage)*pager.PageSize : int(rootPage+1)*pager.PageSize]
	if page[0] != 2 {
		t.Fatalf("expected internal root node (kind=2), got %d", page[0])
	}
	// Corrupt first internal entry key length to exceed page bounds
	binary.LittleEndian.PutUint16(page[13:15], 5000)
	if err := os.WriteFile(dbPath, raw, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	db2, err := btree.Open(dbPath)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer db2.Close()
	if _, _, err := db2.Get("k010"); err == nil {
		t.Fatal("expected error decoding corrupted internal root page")
	}
}
