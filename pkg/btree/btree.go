package btree

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"

	"github.com/tinkerverse-dev/go-btree-db/pkg/pager"
	"github.com/tinkerverse-dev/go-btree-db/pkg/wal"
)

const (
	MaxKeySize   = 512
	MaxValueSize = 2048
)

// KV represents one ordered entry returned by Scan or PrefixScan.
type KV struct {
	Key   string
	Value string
}

// DBStats summarizes structural metrics of the B+Tree on disk.
type DBStats struct {
	Pages         uint32
	Height        int
	InternalNodes int
	LeafNodes     int
	KeyCount      int
}

type txMutation struct {
	deleted bool
	value   string
}

// DB implements a disk-paged B+Tree storage engine protected by a CRC32 WAL.
type DB struct {
	mu        sync.RWMutex
	pager     *pager.Pager
	wal       *wal.WAL
	inTx      bool
	txOps     []wal.Op
	txOverlay map[string]txMutation
	closed    bool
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
		if err := db.checkpointLocked(); err != nil {
			_ = db.Close()
			return nil, err
		}
	}
	return db, nil
}

func validateEntry(key, value string) error {
	if len(key) > MaxKeySize {
		return fmt.Errorf("key length %d exceeds max %d", len(key), MaxKeySize)
	}
	if len(value) > MaxValueSize {
		return fmt.Errorf("value length %d exceeds max %d", len(value), MaxValueSize)
	}
	return nil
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

// Get retrieves value for key if present (including uncommitted writes inside an active transaction).
func (db *DB) Get(key string) (string, bool, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return "", false, errors.New("database is closed")
	}
	if db.inTx {
		if m, ok := db.txOverlay[key]; ok {
			if m.deleted {
				return "", false, nil
			}
			return m.value, true, nil
		}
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

func (db *DB) mergeOverlayRangeLocked(base []KV, matchFn func(k string) bool, limit int) []KV {
	if !db.inTx || len(db.txOverlay) == 0 {
		return base
	}
	merged := make(map[string]string, len(base)+len(db.txOverlay))
	for _, kv := range base {
		merged[kv.Key] = kv.Value
	}
	for k, m := range db.txOverlay {
		if !matchFn(k) {
			continue
		}
		if m.deleted {
			delete(merged, k)
		} else {
			merged[k] = m.value
		}
	}
	keys := make([]string, 0, len(merged))
	for k := range merged {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if limit > 0 && len(keys) > limit {
		keys = keys[:limit]
	}
	out := make([]KV, len(keys))
	for i, k := range keys {
		out[i] = KV{Key: k, Value: merged[k]}
	}
	return out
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
	scanLimit := limit
	if db.inTx && len(db.txOverlay) > 0 {
		scanLimit = 0 // need full range before applying uncommitted overlay and limit
	}
	var out []KV
	for leaf != nil {
		for i, k := range leaf.keys {
			if k < startKey {
				continue
			}
			if endKey != "" && k > endKey {
				return db.mergeOverlayRangeLocked(out, func(key string) bool {
					return key >= startKey && (endKey == "" || key <= endKey)
				}, limit), nil
			}
			out = append(out, KV{Key: k, Value: leaf.values[i]})
			if scanLimit > 0 && len(out) >= scanLimit {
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
	return db.mergeOverlayRangeLocked(out, func(key string) bool {
		return key >= startKey && (endKey == "" || key <= endKey)
	}, limit), nil
}

// PrefixScan returns sorted entries whose keys start with prefix up to limit (0 = unlimited).
func (db *DB) PrefixScan(prefix string, limit int) ([]KV, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return nil, errors.New("database is closed")
	}
	leaf, err := db.findLeaf(db.pager.RootPage, prefix)
	if err != nil {
		return nil, err
	}
	scanLimit := limit
	if db.inTx && len(db.txOverlay) > 0 {
		scanLimit = 0
	}
	var out []KV
	for leaf != nil {
		for i, k := range leaf.keys {
			if k < prefix {
				continue
			}
			if !strings.HasPrefix(k, prefix) {
				return db.mergeOverlayRangeLocked(out, func(key string) bool {
					return strings.HasPrefix(key, prefix)
				}, limit), nil
			}
			out = append(out, KV{Key: k, Value: leaf.values[i]})
			if scanLimit > 0 && len(out) >= scanLimit {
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
	return db.mergeOverlayRangeLocked(out, func(key string) bool {
		return strings.HasPrefix(key, prefix)
	}, limit), nil
}

// Stats walks the B+Tree and computes height, node counts, and total key count.
func (db *DB) Stats() (DBStats, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return DBStats{}, errors.New("database is closed")
	}
	stats := DBStats{Pages: db.pager.PageCount}
	var walk func(id uint32, depth int) error
	walk = func(id uint32, depth int) error {
		n, err := db.loadNode(id)
		if err != nil {
			return err
		}
		if n.kind == kindLeaf {
			stats.LeafNodes++
			stats.KeyCount += len(n.keys)
			if depth > stats.Height {
				stats.Height = depth
			}
			return nil
		}
		stats.InternalNodes++
		for _, child := range n.children {
			if err := walk(child, depth+1); err != nil {
				return err
			}
		}
		return nil
	}
	if err := walk(db.pager.RootPage, 1); err != nil {
		return DBStats{}, err
	}
	return stats, nil
}

// Verify checks structural B+Tree invariants: uniform leaf depth, key ordering, and leaf linkage.
func (db *DB) Verify() error {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return errors.New("database is closed")
	}
	leafDepth := -1
	var leafOrder []uint32
	var allTreeKeys []string

	var walk func(id uint32, depth int, minKey string, hasMin bool, maxKey string, hasMax bool) error
	walk = func(id uint32, depth int, minKey string, hasMin bool, maxKey string, hasMax bool) error {
		n, err := db.loadNode(id)
		if err != nil {
			return err
		}
		for i := 1; i < len(n.keys); i++ {
			if n.keys[i-1] >= n.keys[i] {
				return fmt.Errorf("page %d has unsorted keys %q >= %q", id, n.keys[i-1], n.keys[i])
			}
		}
		if n.kind == kindLeaf {
			if leafDepth == -1 {
				leafDepth = depth
			} else if depth != leafDepth {
				return fmt.Errorf("non-uniform leaf depth %d != %d at page %d", depth, leafDepth, id)
			}
			for _, k := range n.keys {
				if hasMin && k < minKey {
					return fmt.Errorf("leaf %d key %q < separator min %q", id, k, minKey)
				}
				if hasMax && k >= maxKey {
					return fmt.Errorf("leaf %d key %q >= separator max %q", id, k, maxKey)
				}
				allTreeKeys = append(allTreeKeys, k)
			}
			leafOrder = append(leafOrder, id)
			return nil
		}
		if len(n.children) != len(n.keys)+1 {
			return fmt.Errorf("internal page %d has %d keys and %d children", id, len(n.keys), len(n.children))
		}
		for i, childID := range n.children {
			cMin, cHasMin := minKey, hasMin
			cMax, cHasMax := maxKey, hasMax
			if i > 0 {
				cMin, cHasMin = n.keys[i-1], true
			}
			if i < len(n.keys) {
				cMax, cHasMax = n.keys[i], true
			}
			if err := walk(childID, depth+1, cMin, cHasMin, cMax, cHasMax); err != nil {
				return err
			}
		}
		return nil
	}

	if err := walk(db.pager.RootPage, 1, "", false, "", false); err != nil {
		return err
	}

	if len(leafOrder) > 0 {
		curID := leafOrder[0]
		for i, expectedID := range leafOrder {
			if curID != expectedID {
				return fmt.Errorf("leaf chain mismatch at index %d: got page %d want %d", i, curID, expectedID)
			}
			leaf, err := db.loadNode(curID)
			if err != nil {
				return err
			}
			curID = leaf.nextLeaf
		}
		if curID != 0 {
			return fmt.Errorf("leaf chain did not terminate at 0, got %d", curID)
		}
	}
	for i := 1; i < len(allTreeKeys); i++ {
		if allTreeKeys[i-1] >= allTreeKeys[i] {
			return fmt.Errorf("global leaf order broken: %q >= %q", allTreeKeys[i-1], allTreeKeys[i])
		}
	}
	return nil
}

// Begin starts a crash-atomic read-write transaction buffered in memory until Commit.
func (db *DB) Begin() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return errors.New("database is closed")
	}
	if db.inTx {
		return errors.New("transaction already active")
	}
	db.inTx = true
	db.txOps = nil
	db.txOverlay = make(map[string]txMutation)
	return nil
}

// Commit atomically writes buffered mutations to the WAL, applies them to B+Tree pages, and checkpoints.
func (db *DB) Commit() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return errors.New("database is closed")
	}
	if !db.inTx {
		return errors.New("no active transaction")
	}
	ops := db.txOps
	if len(ops) == 0 {
		db.inTx = false
		db.txOps = nil
		db.txOverlay = nil
		return nil
	}
	if err := db.wal.Append(wal.RecBegin, "", ""); err != nil {
		return err
	}
	for _, op := range ops {
		if err := db.wal.Append(op.Type, op.Key, op.Value); err != nil {
			return err
		}
	}
	if err := db.wal.Append(wal.RecCommit, "", ""); err != nil {
		return err
	}
	for _, op := range ops {
		if op.Type == wal.RecPut {
			if err := db.applyPutLocked(op.Key, op.Value); err != nil {
				return err
			}
		} else if op.Type == wal.RecDelete {
			if err := db.applyDeleteLocked(op.Key); err != nil {
				return err
			}
		}
	}
	db.inTx = false
	db.txOps = nil
	db.txOverlay = nil
	return db.checkpointLocked()
}

// Rollback discards all uncommitted operations from the active transaction without modifying disk pages.
func (db *DB) Rollback() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return errors.New("database is closed")
	}
	if !db.inTx {
		return errors.New("no active transaction")
	}
	db.inTx = false
	db.txOps = nil
	db.txOverlay = nil
	return nil
}

// Put inserts or updates a key/value entry durably (or buffers it in an active transaction).
func (db *DB) Put(key, value string) error {
	if err := validateEntry(key, value); err != nil {
		return err
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return errors.New("database is closed")
	}
	if db.inTx {
		db.txOps = append(db.txOps, wal.Op{Type: wal.RecPut, Key: key, Value: value})
		db.txOverlay[key] = txMutation{deleted: false, value: value}
		return nil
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

// Delete removes key if present (or buffers the deletion in an active transaction).
func (db *DB) Delete(key string) error {
	if len(key) > MaxKeySize {
		return fmt.Errorf("key length %d exceeds max %d", len(key), MaxKeySize)
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return errors.New("database is closed")
	}
	if db.inTx {
		db.txOps = append(db.txOps, wal.Op{Type: wal.RecDelete, Key: key})
		db.txOverlay[key] = txMutation{deleted: true}
		return nil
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

		mid := n.bestLeafSplit()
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

	mid := n.bestInternalSplit()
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
	db.inTx = false
	db.txOps = nil
	db.txOverlay = nil
	err1 := db.pager.Close()
	err2 := db.wal.Close()
	if err1 != nil {
		return err1
	}
	return err2
}
