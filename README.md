# GuckiDB

A custom relational database engine built from scratch in Java to explore database internals from first principles.

## Current Status
The storage engine, B+ Tree index, schema-aware binary tuple serialization, crash-safe transactional table layer, and interactive CLI are implemented and tested:

### Storage (`storage`)
- **Disk I/O (`DiskManager`)**: Reads and writes fixed 4KB binary pages using `java.nio.channels.FileChannel` with `force(true)` on writes.
- **Page Abstraction (`Page`)**: `ByteBuffer`-backed 4KB raw page wrapper shared across data and index pages.
- **Slotted-Page Layout (`SlottedPage`)**: Wraps a raw `Page` to store variable-length raw `byte[]` records within 4KB pages, supporting tombstone deletions and in-page compaction while keeping slot IDs stable.
- **Metadata Page (`MetaPage`)**: Persists index header metadata on page 0 (`MAGIC` = `"GUCK"`, schema version, `rootPageId`, and `nextPageId`) so the B+ Tree can reopen cleanly across restarts.
- **Buffer Pool (`BufferPoolManager`)**: Caches a fixed number of raw `Page` frames in memory with pin counting, dirty-page tracking, LRU eviction, explicit page/pool flushing, and runtime metrics (`hits`, `misses`, `evictions`, `cachedPages`, and `poolSize`) exposed via `getStats()`.
- **Write-Ahead Log (`WriteAheadLog`)**: Append-only binary log (`wal.log`) storing raw `byte[]` payloads with a 13-byte header (`opType`, `txId`, `key`, `valueLen`), recording `INSERT`, `UPDATE`, `DELETE`, `BEGIN`, `COMMIT`, and `ROLLBACK` entries with `force(true)` and trailing 4-byte `CRC32C` checksums. Exposes `size()` for reporting log size, and `readAll()` stops cleanly at truncated, corrupted, or unknown-opcode trailing records during recovery.

### Indexing (`index`)
- **B+ Tree Leaf Pages (`BTreeLeafPage`)**: Stores sorted 12-byte `(key, dataPageId, slotId)` entries (up to 340 per 4KB page) with binary search, in-place `RecordId` updates, and `nextLeafPageId` sibling links for range scans.
- **B+ Tree Internal Pages (`BTreeInternalPage`)**: Stores sorted 8-byte `(separatorKey, rightChildPageId)` routing entries with binary-search child lookup.
- **B+ Tree Index (`BTreeIndex`)**: Supports `openOrCreate` (via `MetaPage`), `search(key)`, inclusive `rangeScan(startKey, endKey)`, `scanAllEntries()` across linked leaf pages, `insert(key, dataPageId, slotId)` with leaf splits and cascading multi-level internal splits, and `update(key, newDataPageId, newSlotId)`. Configurable `maxKeys` constructors are included for testing multi-level splits.

### Schema & Serialization (`schema`)
- **Data Types & Columns (`DataType`, `Column`)**: Defines supported column types (`INT`, `LONG`, `BOOL`, `STRING`) and validated `(name, type)` column definitions.
- **Schema (`Schema`)**: Holds an immutable, non-empty list of columns with duplicate rejection and case-insensitive `getColumnIndex(name)` lookup.
- **Tuple (`Tuple`)**: Row container wrapping column values with null checks (`isNull`) and typed getters (`getInt`, `getLong`, `getBool`, `getString`).
- **Binary Serializer (`TupleSerializer`)**: Encodes and decodes `Tuple` instances against a `Schema` using a bit-packed null bitmap (`ceil(columnCount / 8)` bytes) followed by non-null values in schema order, with arity and runtime type validation.

### Table Layer (`table`)
- **Table (`Table`)**: Opened via `Table.openOrCreate(dir, poolSize, schema)`, tying together `data.db` (`SlottedPage`), `index.db` (`BTreeIndex`), and `wal.log` (`WriteAheadLog`) with automatic WAL replay and checkpointing on open.
  - Serializes `Tuple` rows to raw `byte[]` via `TupleSerializer` at the write boundary (`insert`, `upsert`, `update`) and deserializes after unpinning buffer pool frames on reads (`get`, `rangeScan`).
  - Supports `insert`, `upsert`, `get`, `update`, `delete`, `rangeScan`, `begin`, `commit`, `rollback`, `isInTransaction`, `stats`, `compact`, and `flush`.
  - Redo-only transactions buffer uncommitted `byte[]` mutations and maintain an in-memory `Map<Integer, byte[]>` read-your-own-writes overlay for `get()`, applying changes to `data.db`/`index.db` only on `commit()`. Standalone writes outside an active transaction are wrapped in auto-commit `txId`s.
  - Crash recovery (`recoverFromWal()`) advances `nextTxId` past the highest seen `txId` and replays only transactions with a matching `COMMIT` record, ignoring uncommitted and rolled-back writes.
  - `flush()` and `compact()` throw `IllegalStateException` while a transaction is active, and `close()` automatically rolls back any uncommitted transaction before flushing.
  - Strict `insert()` rejects duplicate live keys with `IllegalArgumentException` before writing to the WAL; `upsert()` inserts missing keys or overwrites existing ones (logging `INSERT` or `UPDATE` accordingly).
  - Updates tombstone the old slot and append the new version before updating the index's `RecordId`; deletes tombstone the slot in `SlottedPage`.
  - Re-inserting a previously deleted key reuses its tombstoned index entry via `applyInsertOrReplace()`, which is also used during WAL replay so recovery remains idempotent after partial flushes.
  - `stats()` reports data/index page counts, live vs. tombstoned slots, WAL byte size, and buffer pool metrics.
  - `compact()` rebuilds fresh, tombstone-free `data.db` and `index.db` files by copying raw `byte[]` rows directly without deserializing (also purging deleted keys from the index), swaps them in atomically, reopens storage, and clears `wal.log`.

### CLI (`cli`)
- **Interactive REPL (`GuckiDBCli`)**: Built with Java 25 `IO.readln`/`IO.println` on top of `Table`, persisting data to `gucki-db-data` (or a custom directory passed as the first CLI argument) with a default schema of `(id INT, active BOOL, name STRING)`.
  - Parses row input into typed `Tuple` instances with strict boolean parsing (`true`/`false`), case-insensitive `NULL` handling, and trailing-string preservation.
  - Dynamically switches the prompt to `guckidb(tx)> ` while a transaction is active.
  - Supported commands: `INSERT <key> <id> <active> <name>`, `GET <key>`, `UPDATE <key> <id> <active> <name>`, `UPSERT <key> <id> <active> <name>`, `DELETE <key>`, `BEGIN`, `COMMIT`, `ROLLBACK`, `SCAN <startKey> <endKey>`, `STATS`, `COMPACT`, `FLUSH`, `HELP`, and `EXIT`.

## Project Structure
- `storage` — Disk manager, raw page abstraction, slotted-page layout, metadata page, buffer pool manager, and CRC32C write-ahead log
- `index` — Disk-backed B+ Tree index (`BTreeIndex`, `BTreeLeafPage`, `BTreeInternalPage`)
- `schema` — Column types, table schemas, row tuples, and null-bitmap binary serialization (`DataType`, `Column`, `Schema`, `Tuple`, `TupleSerializer`)
- `table` — Unified schema-aware `Table` API coordinating data pages, index pages, CRUD operations, transactions, stats, compaction, and WAL crash recovery
- `cli` — Interactive command-line REPL (`GuckiDBCli`)
- `execution` — *(Planned)* Query execution operators
- `parser` — *(Planned)* SQL lexer, parser, and planner

## Roadmap
- [x] Fixed 4KB disk page read/write (`DiskManager`, `Page`)
- [x] Slotted-page storage with delete tombstones and compaction (`SlottedPage`)
- [x] Buffer pool manager with pin counts, dirty tracking, and LRU eviction (`BufferPoolManager`)
- [x] B+ Tree indexing with point lookups, linked-leaf range scans, cascading splits, and in-place `RecordId` updates (`BTreeIndex`)
- [x] Persistent `MetaPage` header for reopening `index.db` across restarts
- [x] Multipage `Table` layer with `INSERT`, `GET`, `UPDATE`, `DELETE`, and `SCAN`
- [x] Write-Ahead Log (`wal.log`) with `CRC32C` checksums and crash recovery (`WriteAheadLog`)
- [x] Interactive CLI/REPL (`GuckiDBCli`)
- [x] Engine metrics (`STATS`) and table-level compaction (`COMPACT`) for tombstone reclamation
- [x] Strict `INSERT` duplicate rejection vs. explicit `UPSERT`
- [x] Transactions (`BEGIN` / `COMMIT` / `ROLLBACK`)
- [x] Schemas and binary tuple serialization (`schema`)
- [x] Integrate `TupleSerializer` into `SlottedPage`, `WriteAheadLog`, `Table`, and `GuckiDBCli` (with parameterized multi-type and multi-byte null-bitmap tests)
- [ ] Volcano-style execution engine (Scan, Filter, Project, Join)
- [ ] SQL lexer, parser, and planner

## Testing
Run the test suite with:
```bash
./gradlew test
```

## License
Copyright (c) 2026 André Munter. All rights reserved. See [LICENSE](LICENSE) for details.
