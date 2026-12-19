package table

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/tinkerverse-dev/go-btree-db/pkg/btree"
)

// Schema defines a relational table mapped onto a B+Tree key namespace.
type Schema struct {
	Name       string
	PrimaryKey string
	Indexes    []string
}

// Validate checks schema naming and key definitions.
func (s Schema) Validate() error {
	if strings.TrimSpace(s.Name) == "" || strings.Contains(s.Name, ":") {
		return fmt.Errorf("invalid table name %q", s.Name)
	}
	if strings.TrimSpace(s.PrimaryKey) == "" || strings.Contains(s.PrimaryKey, ":") {
		return fmt.Errorf("invalid primary key column %q", s.PrimaryKey)
	}
	for _, col := range s.Indexes {
		if strings.TrimSpace(col) == "" || strings.Contains(col, ":") {
			return fmt.Errorf("invalid index column %q", col)
		}
	}
	return nil
}

// Row maps column names to string values.
type Row map[string]string

// Table provides primary-key and secondary-index queries backed by btree.DB.
type Table struct {
	mu     sync.Mutex
	db     *btree.DB
	schema Schema
	idxSet map[string]struct{}
}

// Open binds a validated Schema onto db.
func Open(db *btree.DB, schema Schema) (*Table, error) {
	if db == nil {
		return nil, errors.New("btree db cannot be nil")
	}
	if err := schema.Validate(); err != nil {
		return nil, err
	}
	idxSet := make(map[string]struct{}, len(schema.Indexes))
	for _, col := range schema.Indexes {
		idxSet[col] = struct{}{}
	}
	return &Table{db: db, schema: schema, idxSet: idxSet}, nil
}

func (t *Table) pkPrefix() string {
	return "tbl:" + t.schema.Name + ":pk:"
}

func (t *Table) pkKey(pk string) string {
	return t.pkPrefix() + pk
}

func (t *Table) idxKey(col, val, pk string) string {
	return "tbl:" + t.schema.Name + ":idx:" + col + ":" + val + "\x00" + pk
}

func (t *Table) idxPrefix(col, val string) string {
	return "tbl:" + t.schema.Name + ":idx:" + col + ":" + val + "\x00"
}

// Insert inserts a new row atomically with all secondary index entries, rejecting duplicate PKs.
func (t *Table) validateRow(row Row) (string, error) {
	pk := row[t.schema.PrimaryKey]
	if pk == "" || strings.ContainsRune(pk, '\x00') {
		return "", fmt.Errorf("invalid primary key %q", t.schema.PrimaryKey)
	}
	for _, col := range t.schema.Indexes {
		if val, ok := row[col]; ok && strings.ContainsRune(val, '\x00') {
			return "", fmt.Errorf("indexed column %q cannot contain NUL byte", col)
		}
	}
	return pk, nil
}

func (t *Table) Insert(row Row) error {
	pk, err := t.validateRow(row)
	if err != nil {
		return err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, exists, err := t.db.Get(t.pkKey(pk)); err != nil {
		return err
	} else if exists {
		return fmt.Errorf("duplicate primary key %q", pk)
	}
	return t.writeRow(pk, row, nil)
}

// Upsert inserts or replaces a row atomically, removing any stale secondary index entries.
func (t *Table) Upsert(row Row) error {
	pk, err := t.validateRow(row)
	if err != nil {
		return err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	oldRow, exists, err := t.Get(pk)
	if err != nil {
		return err
	}
	if !exists {
		oldRow = nil
	}
	return t.writeRow(pk, row, oldRow)
}

func (t *Table) writeRow(pk string, row, oldRow Row) error {
	raw, err := json.Marshal(row)
	if err != nil {
		return err
	}
	if err := t.db.Begin(); err != nil {
		return err
	}
	if oldRow != nil {
		for _, col := range t.schema.Indexes {
			if oldVal, ok := oldRow[col]; ok {
				if err := t.db.Delete(t.idxKey(col, oldVal, pk)); err != nil {
					_ = t.db.Rollback()
					return err
				}
			}
		}
	}
	if err := t.db.Put(t.pkKey(pk), string(raw)); err != nil {
		_ = t.db.Rollback()
		return err
	}
	for _, col := range t.schema.Indexes {
		if val, ok := row[col]; ok {
			if err := t.db.Put(t.idxKey(col, val, pk), pk); err != nil {
				_ = t.db.Rollback()
				return err
			}
		}
	}
	return t.db.Commit()
}

// Get retrieves a row by primary key.
func (t *Table) Get(pk string) (Row, bool, error) {
	raw, ok, err := t.db.Get(t.pkKey(pk))
	if err != nil || !ok {
		return nil, ok, err
	}
	var row Row
	if err := json.Unmarshal([]byte(raw), &row); err != nil {
		return nil, false, err
	}
	return row, true, nil
}

// Delete removes a row and all of its secondary index entries atomically.
func (t *Table) Delete(pk string) (bool, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	oldRow, exists, err := t.Get(pk)
	if err != nil || !exists {
		return false, err
	}
	if err := t.db.Begin(); err != nil {
		return false, err
	}
	if err := t.db.Delete(t.pkKey(pk)); err != nil {
		_ = t.db.Rollback()
		return false, err
	}
	for _, col := range t.schema.Indexes {
		if val, ok := oldRow[col]; ok {
			if err := t.db.Delete(t.idxKey(col, val, pk)); err != nil {
				_ = t.db.Rollback()
				return false, err
			}
		}
	}
	if err := t.db.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

// FindByIndex returns all rows matching col == val using the B+Tree secondary index.
func (t *Table) FindByIndex(col, val string) ([]Row, error) {
	if _, ok := t.idxSet[col]; !ok {
		return nil, fmt.Errorf("column %q is not indexed", col)
	}
	entries, err := t.db.PrefixScan(t.idxPrefix(col, val), 0)
	if err != nil {
		return nil, err
	}
	rows := make([]Row, 0, len(entries))
	for _, e := range entries {
		row, ok, err := t.Get(e.Value)
		if err != nil {
			return nil, err
		}
		if ok && row[col] == val {
			rows = append(rows, row)
		}
	}
	return rows, nil
}

// RangeByPK scans rows with primary keys in [startPK, endPK] up to limit (0 = unlimited).
func (t *Table) RangeByPK(startPK, endPK string, limit int) ([]Row, error) {
	start := t.pkKey(startPK)
	end := ""
	if endPK != "" {
		end = t.pkKey(endPK)
	}
	entries, err := t.db.Scan(start, end, limit)
	if err != nil {
		return nil, err
	}
	prefix := t.pkPrefix()
	var rows []Row
	for _, e := range entries {
		if !strings.HasPrefix(e.Key, prefix) {
			break
		}
		var row Row
		if err := json.Unmarshal([]byte(e.Value), &row); err != nil {
			return nil, err
		}
		rows = append(rows, row)
	}
	return rows, nil
}
