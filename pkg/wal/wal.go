package wal

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"sync"
)

// RecordType tags each Write-Ahead Log frame.
type RecordType uint8

const (
	RecBegin  RecordType = 1
	RecPut    RecordType = 2
	RecDelete RecordType = 3
	RecCommit RecordType = 4
)

// Op represents one committed key/value mutation recovered from the WAL.
type Op struct {
	Type  RecordType
	Key   string
	Value string
}

// WAL provides CRC32-checksummed Write-Ahead Logging for atomic transactions.
type WAL struct {
	mu   sync.Mutex
	file *os.File
}

// Open opens or creates a WAL file at path.
func Open(path string) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return &WAL{file: f}, nil
}

func encodeFrame(rec RecordType, key, val string) ([]byte, error) {
	if len(key) > math.MaxUint16 {
		return nil, fmt.Errorf("wal key length %d exceeds max %d", len(key), math.MaxUint16)
	}
	if len(val) > 1024*1024-7-len(key) {
		return nil, fmt.Errorf("wal record payload exceeds 1 MiB limit")
	}
	var body bytes.Buffer
	body.WriteByte(byte(rec))
	_ = binary.Write(&body, binary.LittleEndian, uint16(len(key)))
	_ = binary.Write(&body, binary.LittleEndian, uint32(len(val)))
	body.WriteString(key)
	body.WriteString(val)
	payload := body.Bytes()

	frame := make([]byte, 4+len(payload)+4)
	binary.LittleEndian.PutUint32(frame[0:4], uint32(len(payload)))
	copy(frame[4:], payload)
	crc := crc32.ChecksumIEEE(payload)
	binary.LittleEndian.PutUint32(frame[4+len(payload):], crc)
	return frame, nil
}

// Append writes a checksummed WAL frame and syncs on commit.
func (w *WAL) Append(rec RecordType, key, val string) error {
	frame, err := encodeFrame(rec, key, val)
	if err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, err := w.file.Write(frame); err != nil {
		return err
	}
	if rec == RecCommit {
		return w.file.Sync()
	}
	return nil
}

// RecoverCommitted scans the WAL and returns operations belonging to transactions with a valid RecCommit trailer.
func (w *WAL) RecoverCommitted() ([]Op, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}

	var committed []Op
	var pending []Op
	inTx := false

	lenBuf := make([]byte, 4)
	for {
		if _, err := io.ReadFull(w.file, lenBuf); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				break
			}
			return committed, err
		}
		plen := binary.LittleEndian.Uint32(lenBuf)
		if plen < 7 || plen > 1024*1024 {
			break
		}
		buf := make([]byte, plen+4)
		if _, err := io.ReadFull(w.file, buf); err != nil {
			break
		}
		payload := buf[:plen]
		storedCRC := binary.LittleEndian.Uint32(buf[plen:])
		if crc32.ChecksumIEEE(payload) != storedCRC {
			break
		}

		rec := RecordType(payload[0])
		klen := binary.LittleEndian.Uint16(payload[1:3])
		vlen := binary.LittleEndian.Uint32(payload[3:7])
		if int(7+uint32(klen)+vlen) != len(payload) {
			break
		}
		key := string(payload[7 : 7+klen])
		val := string(payload[7+uint32(klen) : 7+uint32(klen)+vlen])

		switch rec {
		case RecBegin:
			pending = nil
			inTx = true
		case RecPut, RecDelete:
			if inTx {
				pending = append(pending, Op{Type: rec, Key: key, Value: val})
			} else {
				committed = append(committed, Op{Type: rec, Key: key, Value: val})
			}
		case RecCommit:
			committed = append(committed, pending...)
			pending = nil
			inTx = false
		}
	}
	_, _ = w.file.Seek(0, io.SeekEnd)
	return committed, nil
}

// Reset truncates the WAL after all committed state has been checkpointed to database pages.
func (w *WAL) Reset() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.file.Truncate(0); err != nil {
		return err
	}
	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	return w.file.Sync()
}

// Close closes the WAL file descriptor.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.file.Close()
}
