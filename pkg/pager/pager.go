package pager

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"sync"
)

const (
	PageSize = 4096
	magic    = uint32(0x42545245) // "BTRE"
)

// Pager manages fixed 4KB page reads/writes and page 0 metadata on disk.
type Pager struct {
	mu        sync.Mutex
	file      *os.File
	RootPage  uint32
	PageCount uint32
}

// Open opens or initializes a paged database file.
func Open(path string) (*Pager, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open db file: %w", err)
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}

	p := &Pager{file: f}
	if info.Size() == 0 {
		p.RootPage = 0
		p.PageCount = 1 // Page 0 reserved for superblock
		if err := p.WriteSuperblock(); err != nil {
			_ = f.Close()
			return nil, err
		}
		return p, nil
	}

	buf := make([]byte, PageSize)
	if _, err := f.ReadAt(buf, 0); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("read superblock: %w", err)
	}
	if binary.LittleEndian.Uint32(buf[0:4]) != magic {
		_ = f.Close()
		return nil, errors.New("invalid database file magic")
	}
	p.RootPage = binary.LittleEndian.Uint32(buf[4:8])
	p.PageCount = binary.LittleEndian.Uint32(buf[8:12])
	if p.PageCount == 0 {
		_ = f.Close()
		return nil, errors.New("corrupt superblock: page count cannot be zero")
	}
	if p.RootPage >= p.PageCount {
		_ = f.Close()
		return nil, fmt.Errorf("corrupt superblock: root page %d out of range [0, %d)", p.RootPage, p.PageCount)
	}
	return p, nil
}

// WriteSuperblock flushes Page 0 metadata to disk.
func (p *Pager) WriteSuperblock() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	buf := make([]byte, PageSize)
	binary.LittleEndian.PutUint32(buf[0:4], magic)
	binary.LittleEndian.PutUint32(buf[4:8], p.RootPage)
	binary.LittleEndian.PutUint32(buf[8:12], p.PageCount)
	if _, err := p.file.WriteAt(buf, 0); err != nil {
		return err
	}
	return p.file.Sync()
}

// AllocPage reserves a new page ID and expands the file.
func (p *Pager) AllocPage() (uint32, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	id := p.PageCount
	zero := make([]byte, PageSize)
	if _, err := p.file.WriteAt(zero, int64(id)*PageSize); err != nil {
		return 0, err
	}
	p.PageCount++
	return id, nil
}

// ReadPage reads a 4096-byte page from disk.
func (p *Pager) ReadPage(id uint32) ([]byte, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if id == 0 || id >= p.PageCount {
		return nil, fmt.Errorf("page id %d out of range [1, %d)", id, p.PageCount)
	}
	buf := make([]byte, PageSize)
	if _, err := p.file.ReadAt(buf, int64(id)*PageSize); err != nil {
		return nil, err
	}
	return buf, nil
}

// WritePage writes a 4096-byte page slice to disk.
func (p *Pager) WritePage(id uint32, data []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(data) != PageSize {
		return fmt.Errorf("expected page size %d, got %d", PageSize, len(data))
	}
	if id == 0 || id >= p.PageCount {
		return fmt.Errorf("page id %d out of range", id)
	}
	_, err := p.file.WriteAt(data, int64(id)*PageSize)
	return err
}

// Sync flushes file buffers to durable storage.
func (p *Pager) Sync() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.file.Sync()
}

// Close flushes the superblock and closes the underlying file.
func (p *Pager) Close() error {
	_ = p.WriteSuperblock()
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.file.Close()
}
