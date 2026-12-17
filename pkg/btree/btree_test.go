package btree_test

import (
	"fmt"
	"path/filepath"
	"testing"

	"github.com/tinkerverse-dev/go-btree-db/pkg/btree"
	"github.com/tinkerverse-dev/go-btree-db/pkg/wal"
)

func TestMultiLevelSplitsPersistenceAndRangeScan(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")
	db, err := btree.Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	const total = 350
	for i := total - 1; i >= 0; i-- {
		k := fmt.Sprintf("item:%04d", i)
		v := fmt.Sprintf("payload-%d", i*2)
		if err := db.Put(k, v); err != nil {
			t.Fatalf("Put(%s): %v", k, err)
		}
	}
	if db.PageCount() <= 4 {
		t.Fatalf("expected multi-page splits, got pageCount=%d", db.PageCount())
	}
	if err := db.Delete("item:0150"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	_ = db.Close()

	// Reopen from disk and verify values, deletion, and leaf-linked Scan
	db2, err := btree.Open(dbPath)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer func() { _ = db2.Close() }()

	if _, ok, _ := db2.Get("item:0150"); ok {
		t.Fatal("expected item:0150 to remain deleted after reopen")
	}
	val, ok, err := db2.Get("item:0299")
	if err != nil || !ok || val != "payload-598" {
		t.Fatalf("unexpected Get(item:0299): val=%q ok=%v err=%v", val, ok, err)
	}

	rows, err := db2.Scan("item:0100", "item:0120", 5)
	if err != nil || len(rows) != 5 {
		t.Fatalf("expected 5 limited scan rows, got %d (err=%v)", len(rows), err)
	}
	if rows[0].Key != "item:0100" || rows[4].Key != "item:0104" {
		t.Fatalf("scan ordering broken: %+v", rows)
	}
}

func TestTransactionRollbackAndWALCrashReplay(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "tx.db")
	db, err := btree.Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	_ = db.Put("acct:1", "100")

	if err := db.Begin(); err != nil {
		t.Fatalf("Begin: %v", err)
	}
	_ = db.Put("acct:1", "0")
	_ = db.Put("acct:2", "999")
	if err := db.Rollback(); err != nil {
		t.Fatalf("Rollback: %v", err)
	}

	if v, ok, _ := db.Get("acct:1"); !ok || v != "100" {
		t.Fatalf("rollback failed to restore acct:1, got %q", v)
	}
	if _, ok, _ := db.Get("acct:2"); ok {
		t.Fatal("rollback failed to undo new key acct:2")
	}
	_ = db.Close()

	// Simulate committed WAL records written before page checkpoint
	w, err := wal.Open(dbPath + ".wal")
	if err != nil {
		t.Fatalf("wal.Open: %v", err)
	}
	_ = w.Append(wal.RecBegin, "", "")
	_ = w.Append(wal.RecPut, "crash:key", "recovered")
	_ = w.Append(wal.RecCommit, "", "")
	// Uncommitted trailing write that must be ignored on recovery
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
	if _, ok, _ := dbRec.Get("crash:uncommitted"); ok {
		t.Fatal("uncommitted WAL record must not be replayed")
	}
}
