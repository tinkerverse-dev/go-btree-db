package btree

import (
	"errors"
	"sort"
	"sync"

	"github.com/tinkerverse-dev/go-btree-db/pkg/pager"
	"github.com/tinkerverse-dev/go-btree-db/pkg/wal"
)

// KV represents one ordered entry returned by Scan.
type KV struct {
	Key   string
	Value string
}

// DB implements a disk-paged B+Tree storage engine protected by a CRC32 WAL.
type DB struct {
	mu      sync.RWMutex
	pager   *pager.Pager
	wal     *wal.WAL
	inTx    bool
	txOps   []wal.Op
	undoOps []wal.Op
	closed  bool
}

// Open opens or initializes a B+Tree database + WAL pair at dbPath / dbPath+".wal".
func Open(dbPath string) (*DB, error) {
	pg, err := pager.Open(dbPath)
	if err != nil {
		return nil, err
	}
	w, err := wal.Open(dbPath + ".wal")
	if err != nil {
		_ = pg.Close()
		return nil, err
	}
	db := &DB{pager: pg, wal: w}
	if pg.RootPage == 0 {
		rootID, err := pg.AllocPage()
		if err != nil {
			_ = db.Close()
			return nil, err
		}
		leaf := &node{id: rootID, kind: kindLeaf}
		if err := db.saveNode(leaf); err != nil {
			_ = db.Close()
			return nil, err
		}
		pg.RootPage = rootID
		if err := pg.WriteSuperblock(); err != nil {
			_ = db.Close()
			return nil, err
		}
	}

	// Replay any committed WAL operations missing from checkpointed pages
	ops, err := w.RecoverCommitted()
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	if len(ops) > 0 {
		for _, op := range ops {
			if op.Type == wal.RecPut {
				if err := db.applyPutLocked(op.Key, op.Value); err != nil {
					_ = db.Close()
					return nil, err
				}
			} else if op.Type == wal.RecDelete {
				if err := db.applyDeleteLocked(op.Key); err != nil {
					_ = db.Close()
					return nil, err
				}
			}
		}
		_ = db.checkpointLocked()
	}
	return db, nil
}

func (db *DB) loadNode(id uint32) (*node, error) {
	raw, err := db.pager.ReadPage(id)
	if err != nil {
		return nil, err
	}
	return decodeNode(id, raw)
}

func (db *DB) saveNode(n *node) error {
	raw, err := n.encode()
	if err != nil {
		return err
	}
	return db.pager.WritePage(n.id, raw)
}

func (db *DB) checkpointLocked() error {
	if err := db.pager.Sync(); err != nil {
		return err
	}
	if err := db.pager.WriteSuperblock(); err != nil {
		return err
	}
	return db.wal.Reset()
}

// Get retrieves value for key if present.
func (db *DB) Get(key string) (string, bool, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return "", false, errors.New("database is closed")
	}
	return db.getLocked(key)
}

func (db *DB) getLocked(key string) (string, bool, error) {
	leaf, err := db.findLeaf(db.pager.RootPage, key)
	if err != nil {
		return "", false, err
	}
	idx := sort.SearchStrings(leaf.keys, key)
	if idx < len(leaf.keys) && leaf.keys[idx] == key {
		return leaf.values[idx], true, nil
	}
	return "", false, nil
}

func (db *DB) findLeaf(pageID uint32, key string) (*node, error) {
	cur, err := db.loadNode(pageID)
	if err != nil {
		return nil, err
	}
	for cur.kind == kindInternal {
		idx := sort.Search(len(cur.keys), func(i int) bool { return key < cur.keys[i] })
		cur, err = db.loadNode(cur.children[idx])
		if err != nil {
			return nil, err
		}
	}
	return cur, nil
}

// Scan iterates sorted entries within [startKey, endKey] up to limit (0 = unlimited).
func (db *DB) Scan(startKey, endKey string, limit int) ([]KV, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return nil, errors.New("database is closed")
	}
	leaf, err := db.findLeaf(db.pager.RootPage, startKey)
	if err != nil {
		return nil, err
	}
	var out []KV
	for leaf != nil {
		for i, k := range leaf.keys {
			if k < startKey {
				continue
			}
			if endKey != "" && k > endKey {
				return out, nil
			}
			out = append(out, KV{Key: k, Value: leaf.values[i]})
			if limit > 0 && len(out) >= limit {
				return out, nil
			}
		}
		if leaf.nextLeaf == 0 {
			break
		}
		leaf, err = db.loadNode(leaf.nextLeaf)
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

// Begin starts an atomic read-write transaction.
func (db *DB) Begin() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.inTx {
		return errors.New("transaction already active")
	}
	db.inTx = true
	db.txOps = nil
	db.undoOps = nil
	return db.wal.Append(wal.RecBegin, "", "")
}

// Commit logs committed mutations to the WAL, checkpoints B+Tree pages, and clears transaction state.
func (db *DB) Commit() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if !db.inTx {
		return errors.New("no active transaction")
	}
	if err := db.wal.Append(wal.RecCommit, "", ""); err != nil {
		return err
	}
	db.inTx = false
	db.txOps = nil
	db.undoOps = nil
	return db.checkpointLocked()
}

// Rollback reverts all uncommitted operations from the active transaction.
func (db *DB) Rollback() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if !db.inTx {
		return errors.New("no active transaction")
	}
	for i := len(db.undoOps) - 1; i >= 0; i-- {
		op := db.undoOps[i]
		if op.Type == wal.RecPut {
			if err := db.applyPutLocked(op.Key, op.Value); err != nil {
				return err
			}
		} else {
			if err := db.applyDeleteLocked(op.Key); err != nil {
				return err
			}
		}
	}
	db.inTx = false
	db.txOps = nil
	db.undoOps = nil
	return db.checkpointLocked()
}

// Put inserts or updates a key/value entry durably.
func (db *DB) Put(key, value string) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return errors.New("database is closed")
	}
	if db.inTx {
		oldVal, existed, err := db.getLocked(key)
		if err != nil {
			return err
		}
		if existed {
			db.undoOps = append(db.undoOps, wal.Op{Type: wal.RecPut, Key: key, Value: oldVal})
		} else {
			db.undoOps = append(db.undoOps, wal.Op{Type: wal.RecDelete, Key: key})
		}
		if err := db.wal.Append(wal.RecPut, key, value); err != nil {
			return err
		}
		return db.applyPutLocked(key, value)
	}
	if err := db.wal.Append(wal.RecBegin, "", ""); err != nil {
		return err
	}
	if err := db.wal.Append(wal.RecPut, key, value); err != nil {
		return err
	}
	if err := db.wal.Append(wal.RecCommit, "", ""); err != nil {
		return err
	}
	if err := db.applyPutLocked(key, value); err != nil {
		return err
	}
	return db.checkpointLocked()
}

// Delete removes key if present.
func (db *DB) Delete(key string) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return errors.New("database is closed")
	}
	if db.inTx {
		oldVal, existed, err := db.getLocked(key)
		if err != nil {
			return err
		}
		if existed {
			db.undoOps = append(db.undoOps, wal.Op{Type: wal.RecPut, Key: key, Value: oldVal})
		}
		if err := db.wal.Append(wal.RecDelete, key, ""); err != nil {
			return err
		}
		return db.applyDeleteLocked(key)
	}
	if err := db.wal.Append(wal.RecBegin, "", ""); err != nil {
		return err
	}
	if err := db.wal.Append(wal.RecDelete, key, ""); err != nil {
		return err
	}
	if err := db.wal.Append(wal.RecCommit, "", ""); err != nil {
		return err
	}
	if err := db.applyDeleteLocked(key); err != nil {
		return err
	}
	return db.checkpointLocked()
}

func (db *DB) applyDeleteLocked(key string) error {
	leaf, err := db.findLeaf(db.pager.RootPage, key)
	if err != nil {
		return err
	}
	idx := sort.SearchStrings(leaf.keys, key)
	if idx >= len(leaf.keys) || leaf.keys[idx] != key {
		return nil
	}
	leaf.keys = append(leaf.keys[:idx], leaf.keys[idx+1:]...)
	leaf.values = append(leaf.values[:idx], leaf.values[idx+1:]...)
	return db.saveNode(leaf)
}

func (db *DB) applyPutLocked(key, val string) error {
	splitKey, rightID, split, err := db.insertRecursive(db.pager.RootPage, key, val)
	if err != nil {
		return err
	}
	if split {
		newRootID, err := db.pager.AllocPage()
		if err != nil {
			return err
		}
		newRoot := &node{
			id:       newRootID,
			kind:     kindInternal,
			keys:     []string{splitKey},
			children: []uint32{db.pager.RootPage, rightID},
		}
		if err := db.saveNode(newRoot); err != nil {
			return err
		}
		db.pager.RootPage = newRootID
		if err := db.pager.WriteSuperblock(); err != nil {
			return err
		}
	}
	return nil
}

func (db *DB) insertRecursive(pageID uint32, key, val string) (string, uint32, bool, error) {
	n, err := db.loadNode(pageID)
	if err != nil {
		return "", 0, false, err
	}

	if n.kind == kindLeaf {
		idx := sort.SearchStrings(n.keys, key)
		if idx < len(n.keys) && n.keys[idx] == key {
			n.values[idx] = val
		} else {
			n.keys = append(n.keys, "")
			copy(n.keys[idx+1:], n.keys[idx:])
			n.keys[idx] = key

			n.values = append(n.values, "")
			copy(n.values[idx+1:], n.values[idx:])
			n.values[idx] = val
		}

		if !n.needsSplit() {
			return "", 0, false, db.saveNode(n)
		}

		mid := len(n.keys) / 2
		rightID, err := db.pager.AllocPage()
		if err != nil {
			return "", 0, false, err
		}
		right := &node{
			id:       rightID,
			kind:     kindLeaf,
			nextLeaf: n.nextLeaf,
			keys:     append([]string(nil), n.keys[mid:]...),
			values:   append([]string(nil), n.values[mid:]...),
		}
		n.keys = n.keys[:mid]
		n.values = n.values[:mid]
		n.nextLeaf = rightID

		if err := db.saveNode(right); err != nil {
			return "", 0, false, err
		}
		if err := db.saveNode(n); err != nil {
			return "", 0, false, err
		}
		return right.keys[0], rightID, true, nil
	}

	idx := sort.Search(len(n.keys), func(i int) bool { return key < n.keys[i] })
	sepKey, rightChildID, childSplit, err := db.insertRecursive(n.children[idx], key, val)
	if err != nil || !childSplit {
		return "", 0, false, err
	}

	n.keys = append(n.keys, "")
	copy(n.keys[idx+1:], n.keys[idx:])
	n.keys[idx] = sepKey

	n.children = append(n.children, 0)
	copy(n.children[idx+2:], n.children[idx+1:])
	n.children[idx+1] = rightChildID

	if !n.needsSplit() {
		return "", 0, false, db.saveNode(n)
	}

	mid := len(n.keys) / 2
	upKey := n.keys[mid]
	rightID, err := db.pager.AllocPage()
	if err != nil {
		return "", 0, false, err
	}
	right := &node{
		id:       rightID,
		kind:     kindInternal,
		keys:     append([]string(nil), n.keys[mid+1:]...),
		children: append([]uint32(nil), n.children[mid+1:]...),
	}
	n.keys = n.keys[:mid]
	n.children = n.children[:mid+1]

	if err := db.saveNode(right); err != nil {
		return "", 0, false, err
	}
	if err := db.saveNode(n); err != nil {
		return "", 0, false, err
	}
	return upKey, rightID, true, nil
}

// PageCount returns allocated page count in the database file.
func (db *DB) PageCount() uint32 {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.pager.PageCount
}

// Close flushes pending state and closes both pager and WAL files.
func (db *DB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return nil
	}
	db.closed = true
	err1 := db.pager.Close()
	err2 := db.wal.Close()
	if err1 != nil {
		return err1
	}
	return err2
}
