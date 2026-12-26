# GuckiDB

A custom relational database engine built from scratch in Java to explore database internals from first principles.

## Current Status
The storage engine foundation is implemented and tested:
- **Disk I/O (`DiskManager`)**: Reads and writes fixed 4KB binary pages using `java.nio.channels.FileChannel`.
- **Slotted-Page Layout (`SlottedPage`)**: Stores variable-length records within 4KB pages, supporting tombstone deletions and in-page compaction while keeping slot IDs stable.
- **Page Abstraction (`Page`)**: `ByteBuffer`-backed 4KB page wrapper.

## Project Structure
- `storage` — Disk manager, page management, and slotted-page layout
- `index` — *(Planned)* B+ Tree / Hash indexing
- `execution` — *(Planned)* Query execution operators
- `parser` — *(Planned)* SQL lexer, parser, and planner
- `cli` — Command-line interface

## Roadmap
- [x] Fixed 4KB disk page read/write (`DiskManager`, `Page`)
- [x] Slotted-page storage with delete tombstones and compaction
- [ ] Multi-page allocation, Record IDs (`RID`), and Buffer Pool
- [ ] Schemas, binary tuple serialization, and `TableHeap`
- [ ] Volcano-style execution engine (Scan, Filter, Project, Join)
- [ ] Indexing (B+ Tree / Hash)
- [ ] SQL lexer, parser, and planner

## License
Copyright (c) 2026 André Munter. All rights reserved. See [LICENSE](LICENSE) for details.
```[cite: 1, 2, 4, 5, 6, 7]
