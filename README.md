# GuckiDB

A custom relational database engine built from scratch in Java to explore database internals from first principles.

## Current Status
The storage engine and B+ Tree indexing layers are implemented and tested:

### Storage (`storage`)
- **Disk I/O (`DiskManager`)**: Reads and writes fixed 4KB binary pages using `java.nio.channels.FileChannel`.
- **Page Abstraction (`Page`)**: `ByteBuffer`-backed 4KB raw page wrapper shared across data and index pages.
- **Slotted-Page Layout (`SlottedPage`)**: Wraps a raw `Page` to store variable-length records within 4KB pages, supporting tombstone deletions and in-page compaction while keeping slot IDs stable.
- **Buffer Pool (`BufferPoolManager`)**: Caches a fixed number of raw `Page` frames in memory with pin counting, dirty-page tracking, LRU eviction, and explicit page/pool flushing.

### Indexing (`index`)
- **B+ Tree Leaf Pages (`BTreeLeafPage`)**: Stores sorted 12-byte `(key, dataPageId, slotId)` entries (up to 340 per 4KB page) with binary search and `nextLeafPageId` sibling links for range scans.
- **B+ Tree Internal Pages (`BTreeInternalPage`)**: Stores sorted 8-byte `(separatorKey, rightChildPageId)` routing entries with binary-search child lookup.
- **B+ Tree Index (`BTreeIndex`)**: Supports `search(key)`, inclusive `rangeScan(startKey, endKey)` across linked leaf pages, and `insert(key, dataPageId, slotId)` with leaf splits and cascading multi-level internal splits returning `RecordId(pageId, slotId)`. Configurable `maxKeys` constructors are included for testing multi-level splits.

## Project Structure
- `storage` — Disk manager, raw page abstraction, slotted-page layout, and buffer pool manager
- `index` — Disk-backed B+ Tree index (`BTreeIndex`, `BTreeLeafPage`, `BTreeInternalPage`)
- `execution` — *(Planned)* Query execution operators
- `parser` — *(Planned)* SQL lexer, parser, and planner
- `cli` — Command-line interface

## Roadmap
- [x] Fixed 4KB disk page read/write (`DiskManager`, `Page`)
- [x] Slotted-page storage with delete tombstones and compaction (`SlottedPage`)
- [x] Buffer pool manager with pin counts, dirty tracking, and LRU eviction (`BufferPoolManager`)
- [x] B+ Tree indexing with point lookups, linked-leaf range scans, and cascading splits (`BTreeIndex`)
- [ ] Multi-page allocation and `TableHeap` integration with schemas / binary tuple serialization
- [ ] Volcano-style execution engine (Scan, Filter, Project, Join)
- [ ] SQL lexer, parser, and planner

## Testing
Run the test suite with:
```bash
./gradlew test
```

## License
Copyright (c) 2026 André Munter. All rights reserved. See [LICENSE](LICENSE) for details.
