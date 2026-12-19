package pager

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestPagerLifecycleAndSuperblockPersistence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pages.db")
	p, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if p.PageCount != 1 || p.RootPage != 0 {
		t.Fatalf("unexpected initial header: root=%d count=%d", p.RootPage, p.PageCount)
	}

	id, err := p.AllocPage()
	if err != nil || id != 1 {
		t.Fatalf("AllocPage: id=%d err=%v", id, err)
	}
	payload := bytes.Repeat([]byte{0xAB}, PageSize)
	if err := p.WritePage(id, payload); err != nil {
		t.Fatalf("WritePage: %v", err)
	}
	p.RootPage = id
	if err := p.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	p2, err := Open(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer p2.Close()
	if p2.RootPage != 1 || p2.PageCount != 2 {
		t.Fatalf("superblock mismatch after reopen: root=%d count=%d", p2.RootPage, p2.PageCount)
	}
	got, err := p2.ReadPage(1)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("ReadPage mismatch: err=%v", err)
	}
}

func TestPagerBoundsAndCorruptionErrors(t *testing.T) {
	dir := t.TempDir()

	// Invalid magic
	badMagic := filepath.Join(dir, "badmagic.db")
	if err := os.WriteFile(badMagic, make([]byte, PageSize), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	if _, err := Open(badMagic); err == nil {
		t.Fatal("expected invalid magic error")
	}

	// Truncated superblock
	trunc := filepath.Join(dir, "trunc.db")
	if err := os.WriteFile(trunc, []byte("BTRE"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	if _, err := Open(trunc); err == nil {
		t.Fatal("expected truncated superblock error")
	}

	// Corrupt superblock: RootPage >= PageCount
	badRoot := filepath.Join(dir, "badroot.db")
	raw := make([]byte, PageSize)
	binary.LittleEndian.PutUint32(raw[0:4], magic)
	binary.LittleEndian.PutUint32(raw[4:8], 5)
	binary.LittleEndian.PutUint32(raw[8:12], 2)
	if err := os.WriteFile(badRoot, raw, 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	if _, err := Open(badRoot); err == nil {
		t.Fatal("expected corrupt root page range error")
	}

	// Out-of-range page IDs & wrong buffer sizes
	p, err := Open(filepath.Join(dir, "bounds.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer p.Close()
	if _, err := p.ReadPage(0); err == nil {
		t.Fatal("ReadPage(0) must fail")
	}
	if _, err := p.ReadPage(1); err == nil {
		t.Fatal("ReadPage(1) before alloc must fail")
	}
	if err := p.WritePage(0, make([]byte, PageSize)); err == nil {
		t.Fatal("WritePage(0) must fail")
	}
	id, _ := p.AllocPage()
	if err := p.WritePage(id, []byte("short")); err == nil {
		t.Fatal("WritePage with wrong buffer size must fail")
	}
}

func TestPagerConcurrentAccess(t *testing.T) {
	p, err := Open(filepath.Join(t.TempDir(), "conc.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer p.Close()

	ids := make([]uint32, 8)
	for i := range ids {
		id, err := p.AllocPage()
		if err != nil {
			t.Fatalf("AllocPage: %v", err)
		}
		ids[i] = id
	}

	var wg sync.WaitGroup
	for i, id := range ids {
		wg.Add(1)
		go func(tag byte, pageID uint32) {
			defer wg.Done()
			buf := bytes.Repeat([]byte{tag}, PageSize)
			if err := p.WritePage(pageID, buf); err != nil {
				t.Errorf("WritePage: %v", err)
				return
			}
			got, err := p.ReadPage(pageID)
			if err != nil || !bytes.Equal(got, buf) {
				t.Errorf("ReadPage mismatch for page %d: err=%v", pageID, err)
			}
		}(byte(i+1), id)
	}
	wg.Wait()
}
