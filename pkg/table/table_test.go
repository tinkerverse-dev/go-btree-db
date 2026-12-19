package table_test

import (
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"github.com/tinkerverse-dev/go-btree-db/pkg/btree"
	"github.com/tinkerverse-dev/go-btree-db/pkg/table"
)

func TestTableCRUDSecondaryIndexAndReopen(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "users.db")
	db, err := btree.Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	schema := table.Schema{Name: "users", PrimaryKey: "id", Indexes: []string{"role", "email"}}
	users, err := table.Open(db, schema)
	if err != nil {
		t.Fatalf("table.Open: %v", err)
	}

	rows := []table.Row{
		{"id": "u01", "name": "Alice", "role": "admin", "email": "alice@example.com"},
		{"id": "u02", "name": "Bob", "role": "editor", "email": "bob@example.com"},
		{"id": "u03", "name": "Carol", "role": "admin", "email": "carol@example.com"},
	}
	for _, r := range rows {
		if err := users.Insert(r); err != nil {
			t.Fatalf("Insert(%s): %v", r["id"], err)
		}
	}
	if err := users.Insert(rows[0]); err == nil {
		t.Fatal("expected duplicate PK error")
	}

	admins, err := users.FindByIndex("role", "admin")
	if err != nil || len(admins) != 2 || admins[0]["id"] != "u01" || admins[1]["id"] != "u03" {
		t.Fatalf("unexpected FindByIndex(role=admin): %+v (err=%v)", admins, err)
	}
	if _, err := users.FindByIndex("name", "Alice"); err == nil {
		t.Fatal("expected error querying non-indexed column")
	}

	// Upsert changes role from admin -> viewer; old index entry must disappear
	if err := users.Upsert(table.Row{"id": "u01", "name": "Alice", "role": "viewer", "email": "alice@example.com"}); err != nil {
		t.Fatalf("Upsert: %v", err)
	}
	admins, _ = users.FindByIndex("role", "admin")
	if len(admins) != 1 || admins[0]["id"] != "u03" {
		t.Fatalf("stale index entry remained after Upsert: %+v", admins)
	}

	// Delete removes both PK row and secondary index entries
	deleted, err := users.Delete("u02")
	if err != nil || !deleted {
		t.Fatalf("Delete u02: deleted=%v err=%v", deleted, err)
	}
	editors, _ := users.FindByIndex("role", "editor")
	if len(editors) != 0 {
		t.Fatalf("expected 0 editors after Delete, got %+v", editors)
	}

	_ = db.Close()

	// Reopen and verify secondary index + PK range scan survive restart
	db2, err := btree.Open(dbPath)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer db2.Close()
	users2, _ := table.Open(db2, schema)

	viewers, err := users2.FindByIndex("role", "viewer")
	if err != nil || len(viewers) != 1 || viewers[0]["name"] != "Alice" {
		t.Fatalf("FindByIndex after reopen failed: %+v (err=%v)", viewers, err)
	}
	rng, err := users2.RangeByPK("u01", "u03", 0)
	if err != nil || len(rng) != 2 || rng[0]["id"] != "u01" || rng[1]["id"] != "u03" {
		t.Fatalf("RangeByPK failed: %+v (err=%v)", rng, err)
	}
}

func TestTableSchemaValidation(t *testing.T) {
	db, err := btree.Open(filepath.Join(t.TempDir(), "val.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

	if _, err := table.Open(nil, table.Schema{Name: "t", PrimaryKey: "id"}); err == nil {
		t.Fatal("expected nil db error")
	}
	for _, bad := range []table.Schema{
		{Name: "", PrimaryKey: "id"},
		{Name: "bad:name", PrimaryKey: "id"},
		{Name: "t", PrimaryKey: ""},
		{Name: "t", PrimaryKey: "id", Indexes: []string{"bad:col"}},
	} {
		if _, err := table.Open(db, bad); err == nil {
			t.Fatalf("expected schema error for %+v", bad)
		}
	}
}

func TestTableRejectsNulIndexInjectionAndHandlesConcurrency(t *testing.T) {
	db, err := btree.Open(filepath.Join(t.TempDir(), "conc-table.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

	tbl, err := table.Open(db, table.Schema{Name: "users", PrimaryKey: "id", Indexes: []string{"role"}})
	if err != nil {
		t.Fatalf("table.Open: %v", err)
	}
	if err := tbl.Insert(table.Row{"id": "bad", "role": "admin\x00spoof"}); err == nil {
		t.Fatal("expected NUL byte in indexed column to be rejected")
	}
	if err := tbl.Insert(table.Row{"id": "bad\x00pk", "role": "admin"}); err == nil {
		t.Fatal("expected NUL byte in primary key to be rejected")
	}

	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 6; i++ {
				pk := fmt.Sprintf("u-%d-%d", id, i)
				if err := tbl.Upsert(table.Row{"id": pk, "role": "member"}); err != nil {
					t.Errorf("Upsert %s: %v", pk, err)
				}
			}
		}(g)
	}
	wg.Wait()
	members, err := tbl.FindByIndex("role", "member")
	if err != nil || len(members) != 24 {
		t.Fatalf("expected 24 concurrent rows indexed, got %d (err=%v)", len(members), err)
	}
}
