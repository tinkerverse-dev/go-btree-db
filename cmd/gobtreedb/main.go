package main

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/tinkerverse-dev/go-btree-db/pkg/btree"
)

func main() {
	tmpDir, err := os.MkdirTemp("", "gobtreedb-demo-*")
	if err != nil {
		os.Exit(1)
	}
	defer os.RemoveAll(tmpDir)

	db, err := btree.Open(filepath.Join(tmpDir, "demo.db"))
	if err != nil {
		fmt.Fprintf(os.Stderr, "open failed: %v\n", err)
		os.Exit(1)
	}
	for i := 0; i < 60; i++ {
		_ = db.Put(fmt.Sprintf("key:%03d", i), fmt.Sprintf("value-%d", i*i))
	}
	rows, _ := db.Scan("key:010", "key:014", 0)
	_ = db.Close()
	fmt.Printf("Inserted 60 keys across %d pages | Scan [key:010..key:014]: %d rows (%s=%s)\n",
		db.PageCount(), len(rows), rows[0].Key, rows[0].Value)
}
