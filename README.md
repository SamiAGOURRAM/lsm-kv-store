# lsm-kv-store

A persistent key-value store in Go, built on a log-structured merge tree (LSM tree). No dependencies outside the standard library.

```go
db, err := lsm.Open("data", nil)
db.Put([]byte("city"), []byte("Rabat"))
v, err := db.Get([]byte("city"))
db.Delete([]byte("city"))
db.Scan([]byte("a"), []byte("m"), func(k, v []byte) bool { return true })
db.Close()
```

## How it works

- **Write-ahead log.** Each write goes to the log first, with a CRC32 checksum per record. By default the log is synced to disk before `Put` returns. After a crash, `Open` replays the log. A record cut by the crash is dropped, and the log is truncated back to the last good record.
- **Memtable.** New writes stay in memory, in a skiplist sorted by key.
- **SSTables.** When the memtable is full (4 MiB by default), it is written to disk as an immutable sorted file. Each file has 4 KiB data blocks with a checksum, an index of the blocks, and a Bloom filter, so a read skips files that cannot hold the key.
- **Reads.** A read looks in the memtable, then in the SSTables from newest to oldest. A delete is stored as a tombstone, which hides older values.
- **Compaction.** When there are more than 4 SSTables, they are merged into one. The newest value of each key wins, and tombstones are dropped.
- **Manifest.** A small file lists the live SSTables and the current log. It is replaced in one step (write, sync, rename), so a crash during a flush or a compaction leaves the old state or the new one. `Open` removes unfinished files.
- **Concurrency.** Reads run in parallel. Writes are serialized.

## Limits

- Compaction merges all tables at once and blocks writes while it runs. It is simple and correct, but slow for large data. Leveled compaction would fix this.
- Flushes also run on the write path.
- One process only: there is no file lock.

## Tests

```sh
go test -race ./...
```

The tests cover crash recovery without `Close`, a torn log record, detection of a damaged table, removal of unfinished files, and 20 000 random operations with flushes, compactions and reopens, checked against a Go map.

## HTTP server

```sh
go run ./cmd/kvserver -addr 127.0.0.1:8080 -dir data
curl -X PUT --data hello localhost:8080/kv/greeting
curl localhost:8080/kv/greeting
curl "localhost:8080/scan?start=a&limit=10"
curl -X DELETE localhost:8080/kv/greeting
```
