# go-btree-db

A persistent B+Tree storage engine in pure Go built on a 4 KB fixed-page disk pager, linked leaf pages for ordered range scans, and a CRC32-framed Write-Ahead Log (WAL) supporting atomic commits, rollbacks, and crash recovery.

Every B+Tree internal and leaf node serializes cleanly into fixed 4096-byte pages (`pkg/pager`), while transactions record mutations into `pkg/wal` before flushing updated tree pages cleanly to disk.

## Architecture

```text
cmd/gobtreedb/
`-- main.go            # CLI smoke test writing keys, crashing/replaying WAL, and scanning
pkg/pager/
`-- pager.go           # Fixed 4096-byte page file manager with Page 0 superblock header
pkg/wal/
`-- wal.go             # CRC32-checksummed Write-Ahead Log with commit/rollback/replay
pkg/btree/
|-- node.go            # Packed leaf and internal 4KB node binary codecs
|-- btree.go           # B+Tree engine: Get, Put, Delete, Scan(start, end, limit), WAL txns
`-- btree_test.go      # Multi-level split, range scan, disk reopen, and WAL recovery tests
```

## Quick Start

```bash
go test -race -v ./...
go run ./cmd/gobtreedb
```

## Scope Boundaries

Keys and values use bounded UTF-8/byte lengths suitable for single-page slotted records without overflow page chains, keeping page splits, leaf links, and WAL frame replay concise and easy to verify.

## License

MIT License. See [LICENSE](LICENSE).
