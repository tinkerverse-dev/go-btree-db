package main

import (
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/tinkerverse-dev/go-btree-db/pkg/btree"
	"github.com/tinkerverse-dev/go-btree-db/pkg/table"
)

func run(stdout, stderr io.Writer) int {
	tmpDir, err := os.MkdirTemp("", "gobtreedb-demo-*")
	if err != nil {
		fmt.Fprintf(stderr, "mkdirtemp failed: %v\n", err)
		return 1
	}
	defer os.RemoveAll(tmpDir)

	db, err := btree.Open(filepath.Join(tmpDir, "demo.db"))
	if err != nil {
		fmt.Fprintf(stderr, "open failed: %v\n", err)
		return 1
	}
	defer db.Close()

	if err := db.Begin(); err != nil {
		fmt.Fprintf(stderr, "begin failed: %v\n", err)
		return 1
	}
	for i := 0; i < 60; i++ {
		if err := db.Put(fmt.Sprintf("key:%03d", i), fmt.Sprintf("value-%d", i*i)); err != nil {
			fmt.Fprintf(stderr, "put failed: %v\n", err)
			return 1
		}
	}
	if err := db.Commit(); err != nil {
		fmt.Fprintf(stderr, "commit failed: %v\n", err)
		return 1
	}

	rows, err := db.Scan("key:010", "key:014", 0)
	if err != nil || len(rows) == 0 {
		fmt.Fprintf(stderr, "scan failed: %v\n", err)
		return 1
	}

	users, err := table.Open(db, table.Schema{Name: "users", PrimaryKey: "id", Indexes: []string{"role"}})
	if err != nil {
		fmt.Fprintf(stderr, "table open failed: %v\n", err)
		return 1
	}
	_ = users.Insert(table.Row{"id": "u1", "name": "Alice", "role": "admin"})
	_ = users.Insert(table.Row{"id": "u2", "name": "Bob", "role": "admin"})
	admins, _ := users.FindByIndex("role", "admin")

	stats, _ := db.Stats()
	if err := db.Verify(); err != nil {
		fmt.Fprintf(stderr, "verify failed: %v\n", err)
		return 1
	}

	fmt.Fprintf(stdout, "B+Tree height=%d pages=%d keys=%d | Scan [key:010..key:014]=%d rows (%s=%s) | Index role=admin: %d rows\n",
		stats.Height, stats.Pages, stats.KeyCount, len(rows), rows[0].Key, rows[0].Value, len(admins))
	return 0
}

func main() {
	os.Exit(run(os.Stdout, os.Stderr))
}
