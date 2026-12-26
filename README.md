# go-btree-db

[![CI](https://github.com/tinkerverse-dev/go-btree-db/actions/workflows/ci.yml/badge.svg)](https://github.com/tinkerverse-dev/go-btree-db/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

A persistent disk-paged B+Tree storage engine in pure Go (zero external dependencies) with fixed 4096-byte pages, linked leaf pages for ordered range/prefix scans, a CRC32-checksummed Write-Ahead Log (WAL) for atomic commits and crash recovery, and a relational secondary-index table layer.

## Architecture

```text
  pkg/table (Relational Schema: PK + Secondary Indexes)
    tbl:<name>:pk:<pk>                 -> JSON row payload
    tbl:<name>:idx:<col>:<val>\0<pk>   -> primary key pointer
         |
         v
  pkg/btree (B+Tree Engine: Get, Put, Delete, Scan, PrefixScan, Tx, Verify)
         |
         +-----------------------------+
         |                             |
         v                             v
  pkg/pager (4096-byte Pages)   pkg/wal (CRC32 Write-Ahead Log)
  +-------------------------+   +-------------------------------+
  | Page 0: Superblock      |   | len(4) | type(1) | klen(2) |  |
  |  magic "BTRE", RootPage |   | vlen(4) | key | val | crc32(4)|
  |  PageCount              |   +-------------------------------+
  +-------------------------+     RecBegin -> RecPut/Del -> RecCommit
  | Page 1..N: Internal &   |     Committed tx replayed on Open();
  |  Leaf nodes (nextLeaf)  |     uncommitted/corrupt tails ignored.
  +-------------------------+
```

## Package Layout

```text
cmd/gobtreedb/
|-- main.go            # CLI demo: splits, range scan, secondary index, invariant check
`-- main_test.go       # CLI execution test
pkg/pager/
|-- pager.go           # Fixed 4KB page manager with Page 0 superblock validation
`-- pager_test.go      # Persistence, corrupt magic/superblock, bounds, and -race tests
pkg/wal/
|-- wal.go             # CRC32-framed WAL with atomic commit detection and Reset()
`-- wal_test.go        # Commit/uncommitted replay, bit-flip CRC corruption, concurrency
pkg/btree/
|-- node.go            # Bounds-checked 4KB binary codecs for leaf and internal nodes
|-- btree.go           # Recursive splits, Scan, PrefixScan, WAL txns, Stats, Verify
`-- btree_test.go      # Multi-level splits, rollback, WAL crash replay, corrupt page tests
pkg/table/
|-- table.go           # Primary-key CRUD and secondary-index queries over btree.DB
`-- table_test.go      # Duplicate PK, upsert index cleanup, delete, reopen persistence
```

## Quick Start

```bash
go test -count=1 -race -v ./...
go run ./cmd/gobtreedb
```

Sample CLI output:

```text
B+Tree height=2 pages=5 keys=64 | Scan [key:010..key:014]=5 rows (key:010=value-100) | Index role=admin: 2 rows
```

## Design Trade-offs

- **Bounded single-page records**: Keys (`<= 512` bytes) and values (`<= 2048` bytes) are validated before entering the WAL so every record fits within a single 4096-byte page without overflow chains.
- **No leaf underflow merge**: `Delete` removes entries in place from leaf pages rather than rebalancing/merging underfilled pages. This keeps page allocation simple and avoids deadlocks while still preserving sorted leaf chains and `Verify()` invariants.
- **Checkpoint-on-commit WAL**: Committed transactions sync pages and superblock then truncate the WAL, keeping startup replay short.
- **Single-writer lock**: `DB` uses `sync.RWMutex` for concurrent readers and serialized writers; multi-version concurrency control (MVCC) and a SQL parser are out of scope.

## License

MIT License. See [LICENSE](LICENSE).
