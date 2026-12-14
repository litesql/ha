---
layout: home
title: HA - Highly Available SQLite Cluster
---

![HA logo](https://github.com/litesql/ha/blob/main/ha.png?raw=true)

HA runs SQLite databases as a highly available service. It exposes SQLite over HTTP, gRPC, MySQL and PostgreSQL wire protocols, and replicates changes between nodes using NATS JetStream. Choose leaderless replication, leader-based write routing, or synchronous two-phase commit (2PC), and select from stock WAL, Multiwriter (`vfs=multiwriter`), or HC-Tree (`hctree=1`) storage engines depending on the concurrency, durability, and consistency your application needs.

- [Features](#features)
- [Quick start](#quick-start)
- [Cluster modes](#cluster-modes)
- [Storage engine configurations and benchmarks](#storage-engine-configurations-and-benchmarks)
- [Known limitations and unsupported features](#known-limitations-and-unsupported-features)
- [Installation](#installation)
- [Clients and protocols](#clients-and-protocols)
- [HTTP API](#http-api)
- [Replication and CDC](#replication-and-cdc)
- [Observability](#observability)
- [Proxy and source replication](#proxy-and-source-replication)
- [Cross-database queries](#cross-database-queries)
- [Transaction history and undo](#transaction-history-and-undo)
- [Configuration](#configuration)

## Features

- SQLite databases replicated across nodes using embedded or external NATS JetStream.
- Leaderless writes with built-in (`lww`, `column:<column>`) or custom Go-script conflict handling, leader-based write routing, and 2PC-coordinated transactions.
- Three SQLite storage and concurrency configurations: stock **WAL**, **Multiwriter** (`vfs=multiwriter` with group commit and row-level rebase), and **HC-Tree** (`hctree=1` optimistic row/key-range MVCC).
- Embedded read/write replicas with the [go-ha database/sql driver](https://github.com/litesql/go-ha) and read-only replicas with the [ha-sync SQLite extension](https://github.com/litesql/ha-sync).
- HTTP and Connect/gRPC APIs, [JDBC driver](https://github.com/litesql/jdbc-ha), plus MySQL and PostgreSQL wire-protocol endpoints.
- OpenAPI specification, interactive API docs, and a streamable HTTP MCP endpoint (`/mcp`) with `databases`, `schema`, `query`, `history`, and `undo` tools.
- Database snapshots, transaction history, undo operations, and cross-database queries.
- OpenTelemetry metrics, logs, and traces exported over OTLP/HTTP (`--observability`).
- Proxying and replicating MySQL or PostgreSQL sources, and consuming Debezium change events from Kafka.

## Quick start

Start a node with an on-disk database and PostgreSQL wire protocol enabled:

```sh
mkdir db1 db2
```

```sh
ha -n node1 --pg-port 5432 file:db1/mydatabase.db
```

Start a second node connected to the first node's NATS server:

```sh
ha -n node2 --port 8081 --pg-port 5433 --nats-port 0 \
  --replication-url nats://localhost:4222 file:db2/mydatabase.db
```

Create and query a table through the HTTP API:

```sh
curl -H 'Content-Type: application/json' -d '[
  {"sql":"CREATE TABLE IF NOT EXISTS users (id INTEGER PRIMARY KEY, name TEXT)"},
  {"sql":"INSERT INTO users (id, name) VALUES (1, :name)","params":{"name":"HA user"}}
]' http://localhost:8080/query
```

Check that the change has replicated:

```sh
curl -H 'Content-Type: application/json' -d \
  '{"sql":"SELECT * FROM users"}' http://localhost:8081/query
```

The default HTTP and gRPC port is `8080`. PostgreSQL and MySQL wire servers are disabled unless their respective ports are configured. See [Installation](#installation) and the `examples/` directory for multi-node Docker Compose topologies.

## Cluster modes

Choose one mode based on the guarantees and failure behavior your application needs. Ready-to-run topologies are in the [leaderless example](https://github.com/litesql/ha/tree/main/examples/leaderless), [leader-based example](https://github.com/litesql/ha/tree/main/examples/leader-based), and [2PC example](https://github.com/litesql/ha/tree/main/examples/2pc).

### Leaderless replication

Nodes consume changes from a shared NATS JetStream stream, and clients can write to any node. JetStream delivers messages at least once; HA makes supported DML operations replayable and uses last-writer-wins conflict handling by default. Concurrent writes to the same data across nodes can still produce conflicts or temporary differences between nodes. Use `--conflict-resolution` (`lww` or `column:<column>`) or a custom `--interceptor` Go script when application-specific conflict handling is required.

Start from the [leaderless Compose example](https://github.com/litesql/ha/blob/main/examples/leaderless/docker-compose.yml). Nodes must be configured to use the same NATS deployment and compatible replication stream settings.

### Leader-based replication

Leader-based mode routes writes through a single leader node to avoid cross-node write conflicts. Configure `--leader-addr` to enable leader election, or `--leader-static` on a node to route writes to a fixed leader. Leader communication uses the Connect/gRPC service on the HTTP server port; set `--grpc-insecure` only on a trusted network.

Start from the [leader-based Compose example](https://github.com/litesql/ha/blob/main/examples/leader-based/docker-compose.yml). Write availability depends on the configured leader behavior and reachable cluster services (local write concurrency on the leader can still be scaled with `vfs=multiwriter` or `hctree=1`).

### Synchronous two-phase commit (2PC)

2PC coordinates a transaction with every configured peer before reporting it committed. It is intended for applications that need coordinated commits across the participating HA nodes rather than leaderless conflict resolution.

Enable 2PC through the SQLite DSN query parameters supplied to HA. Set `2pcPeers` to the comma-separated HTTP(S) addresses of the other nodes; configure each node with the other participants in the same cluster. Peer addresses must be reachable from the HA containers or processes. The coordination uses the HA Connect/gRPC service exposed on each node's HTTP port.

The provided Compose topology demonstrates three nodes:

```sh
docker compose -f examples/2pc/docker-compose.yml up
```

Its DSNs use the same pattern as this abbreviated two-node example:

```text
file:/data/db.sqlite?_journal=WAL&2pcPeers=http://node2:8080
```

On node 2, configure `2pcPeers=http://node1:8080`. For three or more nodes, list every other participant, separated by commas, as in the Compose example.

The `2pcTimeout` DSN parameter sets the coordination timeout; it defaults to `60s`. For example:

```text
file:/data/db.sqlite?_journal=WAL&2pcPeers=http://node2:8080&2pcTimeout=15s
```

The coordinator persists commit decisions locally and retries recovery on startup. A transaction can commit locally but return `ErrTwoPhaseCommitPending` if a remote commit cannot be confirmed; treat that as a pending outcome, not proof that the transaction was rolled back. Ensure every peer address remains stable and reachable, and protect peer traffic with appropriate network controls and authentication in production.

## Storage engine configurations and benchmarks

HA supports three SQLite storage and concurrency configurations per database DSN (or globally via `--db-params`):

1. **WAL (Stock SQLite Write-Ahead Logging)** — default single-writer, multi-reader engine.
2. **Multiwriter (`vfs=multiwriter`)** — snapshot-isolated multi-writer VFS with per-writer private WALs, row-level rebase (`mw_rebase=1`), and group commit.
3. **HC-Tree (`hctree=1`)** — high-concurrency optimistic row/key-range MVCC B-tree backend (`BEGIN CONCURRENT`).

### Best approaches (decision guide)

| Workload / Requirement | Recommended Engine | Key Settings & Why |
|---|---|---|
| **General purpose, read-heavy, single/low writer concurrency, or in-memory (`-m`)** | **WAL** (`CGO_ENABLED=1` preferred) | Add `_txlock=immediate` to avoid read-to-write upgrade deadlocks. Full SQLite compatibility (`GET /download`, `--snapshot-interval`, `VACUUM`, crash recovery, all OS/architectures). |
| **Concurrent writers needing on-disk crash durability (`_sync=FULL` / `NORMAL`), low p99 tail latency, and online backups** | **Multiwriter** (`CGO_ENABLED=1` & `0`) | Use `vfs=multiwriter&mw_rebase=1&_txlock=immediate` + `--async-replication`. Delivers **up to 21x higher throughput** and **~364x lower p99 latency** than WAL under `_sync=FULL` via group commit, **up to 1.6x higher throughput** (**8x–15x lower p99**) on shared-page updates with `mw_rebase=1`, and **up to 2.3x higher throughput** on replicated writes (`w=4`). |
| **Maximum concurrent write & read-modify-write throughput where cluster replication provides durability** | **HC-Tree** (`CGO_ENABLED=1` for peak speed; also `CGO_ENABLED=0` on POSIX) | Pair `hctree=1` with `--async-replication` (`BEGIN CONCURRENT` is used automatically; `_txlock=concurrent` may also be set explicitly). Scales across CPU cores with row/key-range validation (**1.9x–5.7x faster** than WAL across concurrent updates, batch inserts, replicated writes, and `SELECT`+`UPDATE` transactions). |

**Cross-cutting best practices for concurrent writes (`multiwriter` & `hctree`):**

- **Always enable `--async-replication` (or `2pcPeers`) when replicating**: SQLite invokes commit hooks *before* snapshot conflict validation completes. `--async-replication` persists changesets into an internal transactional outbox (`ha_outbox` with sharded 63-bit rowids) inside the same SQLite transaction so `SQLITE_BUSY_SNAPSHOT` rollbacks never publish aborted changesets to NATS.
- **Avoid monotonic auto-generated rowids under heavy concurrent `INSERT`s**: Omitting `INTEGER PRIMARY KEY` values or using `AUTOINCREMENT` forces every writer onto the rightmost B-tree leaf page (and `sqlite_sequence`). Supply explicit sharded, UUIDv7/random, or partitioned 64-bit keys so concurrent inserts land on distinct pages/ranges.
- **Size `--concurrent-queries` to match peak concurrency**: `--concurrent-queries` (default `50`) sets `MaxOpenConns` on the underlying `sql.DB` pool. Increase it if more than 50 clients execute concurrent transactions.
- **Run schema migrations (`DDL`) outside peak write bursts**: Both `multiwriter` and `hctree` validate schema cookies across concurrent writers; running `CREATE`/`ALTER`/`DROP` during heavy writes stalls or aborts overlapping transactions.

### How to configure each engine

#### 1. WAL (default)

WAL is enabled out of the box. Adding `_txlock=immediate` is recommended for write workloads so read-then-write transactions acquire the write lock up front instead of failing with `SQLITE_BUSY` mid-transaction:

```sh
ha -n node1 \
  --db-params "_journal=WAL&_sync=NORMAL&_timeout=5000&_txlock=immediate" \
  "file:db1/app.db"
```

Or per database at runtime (`--create-db-dir` must be set):

```sql
CREATE DATABASE "orders.db?_journal=WAL&_sync=NORMAL&_timeout=5000&_txlock=immediate";
```

#### 2. Multiwriter (`vfs=multiwriter`)

Supported in both `CGO_ENABLED=1` builds (official Docker image / `go build`) and `CGO_ENABLED=0` builds (pre-built GitHub Release binaries on `linux`, `darwin`, and `windows` `amd64`/`arm64`). Enable `--async-replication` and pass `vfs=multiwriter&mw_rebase=1&_txlock=immediate`:

```sh
CGO_ENABLED=1 go build -o ha .

ha -n node1 \
  --async-replication \
  --concurrent-queries 64 \
  --db-params "vfs=multiwriter&mw_rebase=1&_txlock=immediate&_journal=WAL&_sync=NORMAL&_timeout=5000" \
  "file:db1/app.db"
```

Useful `multiwriter` URI parameters:

- `vfs=multiwriter`: Enables the multiwriter engine for the database (`SQLITE_OPEN_URI`).
- `mw_rebase=1`: Replays non-conflicting point `INSERT`/`UPDATE`/`DELETE` statements that land on the same 4 KB page instead of rejecting with `SQLITE_BUSY_SNAPSHOT`.
- `_sync=FULL`: Enables full disk durability per commit while batching concurrent writers into shared group `fsync` calls (`mw_spec=1` is enabled by default).
- `mw_mp=1`: Enables shared-memory multi-process coordination (`<db>-mw*` segments) when multiple OS processes open the same database file.
- `mw_profile=small` / `mw_log_max_mb=<N>`: Tunes page-cache footprint and log size before background compaction.

#### 3. HC-Tree (`hctree=1`)

Supported on Linux and macOS in both `CGO_ENABLED=1` builds (official Docker image / `make build` — fastest) and `CGO_ENABLED=0` builds. Opening a new file, an existing stock SQLite database, or restoring from `--from-latest-snapshot` with `hctree=1` automatically formats or converts the database to HC-Tree via `VACUUM INTO`, and HA's driver automatically runs write transactions and autocommit writes with `BEGIN CONCURRENT` (`_txlock=concurrent` can also be set explicitly):

```sh
CGO_ENABLED=1 go build -o ha .

ha -n node1 \
  --async-replication \
  --concurrent-queries 64 \
  --db-params "hctree=1&_txlock=concurrent&_timeout=5000" \
  "file:db1/app.db"
```

Optional HC-Tree tuning pragmas (apply on a new database before creating tables; `page_size` is also honored when converting a stock SQLite database):

- `_page_size=1024` (`CGO_ENABLED=1`) / `_pragma=page_size(1024)` (`CGO_ENABLED=0`), or `PRAGMA page_size = 1024;` before initial DDL: Smaller 1 KB pages can reduce page-split contention on small-row high-contention tables.
- `_pragma=hct_ndbfile(4)` or `PRAGMA hct_ndbfile = 4;` (1–127): Shards physical page storage across multiple files (`app.db-1` .. `app.db-4`) to reduce filesystem contention on large datasets.

You can also manually convert a stock SQLite database into a new HC-Tree database via SQL (use `?local=true` when replication is enabled):

```sql
VACUUM main INTO 'file:/path/to/new.db?hctree=1';
```

### Benchmark results

Benchmarks were executed through HA's `internal/sqlite` engine (including HA's transaction management and busy-backoff retry path) on Linux `x86_64` (Intel Core i7-8665U, 4 cores / 8 threads, NVMe SSD `ext4`, Go 1.27.3). All runs completed with **0 errors**.

#### CGO (`CGO_ENABLED=1` / Docker image) — all 3 configurations head-to-head

Compiling with `CGO_ENABLED=1` removes pure-Go `libc` translation overhead and delivers the highest peak throughput across WAL, Multiwriter (shared-page rebase, moderate concurrency, and `_sync=FULL` group commit), and HC-Tree:

| Workload (`CGO_ENABLED=1`) | Writers | WAL (`_txlock=immediate`) | Multiwriter (`mw_rebase=1`) | HC-Tree (`_txlock=concurrent`) | Best Gain vs. WAL |
|---|---:|---:|---:|---:|---|
| **Disjoint Updates** (10k rows, `_sync=NORMAL`) | 1 | **22,104 tx/s** (p99 0.07ms) | 13,542 tx/s\* (p99 0.14ms) | 18,027 tx/s (p99 0.12ms) | WAL 1.23x faster at `w=1` |
| **Disjoint Updates** (10k rows, `_sync=NORMAL`) | 4 | 22,164 tx/s (p99 2.96ms) | 33,040 tx/s\* (p99 0.40ms) | **49,339 tx/s** (p99 **0.28ms**) | **HC-Tree 2.2x** (Multiwriter 1.5x) |
| **Disjoint Updates** (10k rows, `_sync=NORMAL`) | 16 | 20,074 tx/s (p99 18.32ms) | 4,931 tx/s (p99 5.10ms) | **61,352 tx/s** (p99 **4.51ms**) | **HC-Tree 3.1x** (**4.1x lower p99**) |
| **Disjoint Updates** (10k rows, `_sync=NORMAL`) | 32 | 19,107 tx/s (p99 33.49ms) | 4,868 tx/s (p99 9.69ms) | **62,416 tx/s** (p99 **8.58ms**) | **HC-Tree 3.3x** (**3.9x lower p99**) |
| **Shared-Page Updates** (64 rows on 1 leaf page) | 4 | 19,640 tx/s (p99 3.08ms) | 22,413 tx/s (p99 0.38ms) | **51,443 tx/s** (p99 **0.26ms**) | **HC-Tree 2.6x** (MW 1.1x; **8.2x lower p99**) |
| **Shared-Page Updates** (64 rows on 1 leaf page) | 16 | 18,831 tx/s (p99 18.37ms) | 28,840 tx/s (p99 **1.85ms**) | **60,777 tx/s** (p99 4.51ms) | **HC-Tree 3.2x**; MW **1.5x** (**10.0x lower p99**) |
| **Shared-Page Updates** (64 rows on 1 leaf page) | 32 | 18,042 tx/s (p99 33.51ms) | 28,046 tx/s (p99 **4.10ms**) | **60,841 tx/s** (p99 9.91ms) | **HC-Tree 3.4x**; MW **1.6x** (**8.2x lower p99**) |
| **Read-Modify-Write Tx** (`SELECT` + `UPDATE`) | 16 | 7,667 tx/s (p99 53.51ms) | 4,585 tx/s (p99 **6.01ms**) | **40,561 tx/s** (p99 6.36ms) | **HC-Tree 5.3x**; MW **8.9x lower p99** |
| **Read-Modify-Write Tx** (`SELECT` + `UPDATE`) | 32 | 8,248 tx/s (p99 78.60ms) | 4,600 tx/s (p99 **10.38ms**) | **41,120 tx/s** (p99 13.58ms) | **HC-Tree 5.0x**; MW **7.6x lower p99** |
| **Batch Inserts** (20 rows/tx, sharded PKs) | 4 | 4,652 tx/s (p99 8.54ms) | 8,437 tx/s (p99 2.72ms) | **10,744 tx/s** (p99 **0.99ms**) | **HC-Tree 2.3x** (Multiwriter 1.8x) |
| **Batch Inserts** (20 rows/tx, sharded PKs) | 16 | 4,767 tx/s (p99 54.03ms) | 4,945 tx/s (p99 23.03ms) | **11,551 tx/s** (p99 **12.77ms**) | **HC-Tree 2.4x** (231k rows/s) |
| **Mixed 80% Read / 20% Write** | 16 | 46,461 ops/s (p99 5.62ms) | 31,288 ops/s\* (p99 5.31ms) | **101,581 ops/s** (p99 **2.91ms**) | **HC-Tree 2.2x** (**1.9x lower p99**) |
| **Mixed 80% Read / 20% Write** | 32 | 49,293 ops/s (p99 10.24ms) | 27,759 ops/s (p99 11.23ms) | **108,674 ops/s** (p99 **6.35ms**) | **HC-Tree 2.2x** (**1.6x lower p99**) |
| **Hot-Row Contention** (all writers on 4 rows) | 16 | 19,081 tx/s (p99 18.36ms) | 9,417 tx/s (p99 8.88ms) | **36,692 tx/s** (p99 **5.62ms**) | **HC-Tree 1.9x** (**3.3x lower p99**) |
| **Crash-Durable Updates** (`_sync=FULL`, 10k rows) | 16 | 541 tx/s (p99 730.83ms) | **4,754 tx/s** (p99 **5.57ms**) | *N/A (no crash recovery)* | **Multiwriter 8.8x** (**131x lower p99**) |
| **Crash-Durable Updates** (`_sync=FULL`, 10k rows) | 32 | 390 tx/s (p99 2,432ms) | **8,195 tx/s** (p99 **6.67ms**) | *N/A (no crash recovery)* | **Multiwriter 21.0x** (**364x lower p99**) |
| **Replicated Cluster Writes** (`--async-replication`) | 4 | 5,644 tx/s (p99 3.94ms) | 13,147 tx/s (p99 1.63ms) | **24,360 tx/s** (p99 **0.39ms**) | **HC-Tree 4.3x** (Multiwriter 2.3x) |
| **Replicated Cluster Writes** (`--async-replication`) | 16 | 6,449 tx/s (p99 33.57ms) | 3,717 tx/s\* (p99 11.20ms) | **33,034 tx/s** (p99 **8.43ms**) | **HC-Tree 5.1x** (**4.0x lower p99**) |
| **Replicated Cluster Writes** (`--async-replication`) | 32 | 6,720 tx/s (p99 103.73ms) | 3,978 tx/s\* (p99 20.32ms) | **32,971 tx/s** (p99 **17.49ms**) | **HC-Tree 4.9x** (**5.9x lower p99**) |

#### Pure-Go (`CGO_ENABLED=0` / release binaries) — all 3 configurations head-to-head

| Workload (`CGO_ENABLED=0`) | Writers | WAL (`_txlock=immediate`) | Multiwriter (`mw_rebase=1`) | HC-Tree (`_txlock=concurrent`) | Best Gain vs. WAL |
|---|---:|---:|---:|---:|---|
| **Disjoint Updates** (10k rows, `_sync=NORMAL`) | 1 | **18,697 tx/s** (p99 0.07ms) | 10,629 tx/s (p99 0.19ms) | 15,005 tx/s (p99 0.14ms) | WAL 1.25x faster at `w=1` |
| **Disjoint Updates** (10k rows, `_sync=NORMAL`) | 4 | 18,235 tx/s (p99 3.22ms) | 25,512 tx/s (p99 0.39ms) | **42,405 tx/s** (p99 **0.28ms**) | **HC-Tree 2.3x** (Multiwriter 1.4x) |
| **Disjoint Updates** (10k rows, `_sync=NORMAL`) | 16 | 17,366 tx/s (p99 18.38ms) | 15,349 tx/s (p99 **1.48ms**) | **54,231 tx/s** (p99 4.25ms) | **HC-Tree 3.1x**; MW **12.4x lower p99** |
| **Disjoint Updates** (10k rows, `_sync=NORMAL`) | 32 | 15,097 tx/s (p99 35.19ms) | 14,282 tx/s (p99 **3.01ms**) | **51,910 tx/s** (p99 9.82ms) | **HC-Tree 3.4x**; MW **11.7x lower p99** |
| **Shared-Page Updates** (64 rows on 1 leaf page) | 4 | 14,454 tx/s (p99 3.23ms) | 13,554 tx/s (p99 0.70ms) | **40,191 tx/s** (p99 **0.29ms**) | **HC-Tree 2.8x** (**11.3x lower p99**) |
| **Shared-Page Updates** (64 rows on 1 leaf page) | 16 | 15,359 tx/s (p99 18.43ms) | 18,138 tx/s (p99 **2.15ms**) | **52,223 tx/s** (p99 4.65ms) | **HC-Tree 3.4x**; MW **8.6x lower p99** |
| **Shared-Page Updates** (64 rows on 1 leaf page) | 32 | 14,522 tx/s (p99 53.49ms) | 20,805 tx/s (p99 **3.46ms**) | **52,521 tx/s** (p99 9.66ms) | **HC-Tree 3.6x**; MW **15.5x lower p99** |
| **Read-Modify-Write Tx** (`SELECT` + `UPDATE`) | 16 | 6,270 tx/s (p99 53.57ms) | 14,157 tx/s (p99 **1.68ms**) | **35,565 tx/s** (p99 6.70ms) | **HC-Tree 5.7x**; MW **2.3x** (**31.8x lower p99**) |
| **Read-Modify-Write Tx** (`SELECT` + `UPDATE`) | 32 | 6,988 tx/s (p99 103.69ms) | 13,876 tx/s (p99 **3.11ms**) | **36,111 tx/s** (p99 15.52ms) | **HC-Tree 5.2x**; MW **2.0x** (**33.3x lower p99**) |
| **Batch Inserts** (20 rows/tx, sharded PKs) | 4 | 4,435 tx/s (p99 8.58ms) | 7,214 tx/s (p99 2.37ms) | **9,964 tx/s** (p99 **0.91ms**) | **HC-Tree 2.2x** (Multiwriter 1.6x) |
| **Batch Inserts** (20 rows/tx, sharded PKs) | 16 | 4,392 tx/s (p99 54.01ms) | 4,152 tx/s\* (p99 21.85ms) | **12,510 tx/s** (p99 **17.89ms**) | **HC-Tree 2.8x** (250k rows/s) |
| **Mixed 80% Read / 20% Write** | 16 | 48,193 ops/s (p99 4.74ms) | 45,871 ops/s (p99 3.63ms) | **86,736 ops/s** (p99 **2.46ms**) | **HC-Tree 1.8x** (**1.9x lower p99**) |
| **Mixed 80% Read / 20% Write** | 32 | 49,563 ops/s (p99 9.00ms) | 43,337 ops/s (p99 8.30ms) | **88,598 ops/s** (p99 **5.84ms**) | **HC-Tree 1.8x** (**1.5x lower p99**) |
| **Hot-Row Contention** (all writers on 4 rows) | 16 | 15,403 tx/s (p99 18.43ms) | 10,445 tx/s (p99 **4.61ms**) | **32,797 tx/s** (p99 6.00ms) | **HC-Tree 2.1x**; MW **4.0x lower p99** |
| **Crash-Durable Updates** (`_sync=FULL`, 10k rows) | 16 | 511 tx/s (p99 831.55ms) | **4,453 tx/s** (p99 **5.12ms**) | *N/A (no crash recovery)* | **Multiwriter 8.7x** (**162x lower p99**) |
| **Crash-Durable Updates** (`_sync=FULL`, 10k rows) | 32 | 473 tx/s (p99 1,832ms) | **7,565 tx/s** (p99 **6.41ms**) | *N/A (no crash recovery)* | **Multiwriter 16.0x** (**286x lower p99**) |
| **Replicated Cluster Writes** (`--async-replication`) | 4 | 4,907 tx/s (p99 8.41ms) | 11,520 tx/s (p99 1.02ms) | **21,884 tx/s** (p99 **0.40ms**) | **HC-Tree 4.5x** (Multiwriter 2.3x) |
| **Replicated Cluster Writes** (`--async-replication`) | 16 | 5,558 tx/s (p99 53.68ms) | 8,511 tx/s (p99 **8.67ms**) | **28,295 tx/s** (p99 9.35ms) | **HC-Tree 5.1x** (Multiwriter 1.5x) |
| **Replicated Cluster Writes** (`--async-replication`) | 32 | 5,385 tx/s (p99 104.59ms) | 7,437 tx/s (p99 **17.31ms**) | **29,010 tx/s** (p99 21.08ms) | **HC-Tree 5.4x** (Multiwriter 1.4x) |

*\*Base `vfs=multiwriter` (without `mw_rebase=1`) is slightly faster when pages rarely collide or when multi-statement transactions bypass rebase (`34,188` vs. `33,040 tx/s` at `w=4` CGO disjoint updates, `5,558` vs. `3,717 tx/s` at `w=16` CGO replicated writes). When distinct rows share 4 KB leaf pages, enabling `mw_rebase=1` boosts throughput by **1.7x–2.9x** (`28,046` vs. `9,740 tx/s` on CGO `SharedPageUpdate` at `w=32`, `20,805` vs. `9,338 tx/s` on Pure-Go `SharedPageUpdate` at `w=32`, and `13,147` vs. `7,846 tx/s` on CGO `ReplicatedAsync` at `w=4`).*

**CGO vs. Pure-Go on `vfs=multiwriter`:** `CGO_ENABLED=1` delivers higher `multiwriter` throughput when concurrency matches hardware threads (`33,040` vs. `25,512 tx/s` at `w=4`), when `mw_rebase=1` coalesces shared-page writes (`28,840` vs. `18,138 tx/s` at `w=16`), and under `_sync=FULL` group commit (`8,195` vs. `7,565 tx/s` at `w=32`). On `_sync=NORMAL` workloads where un-paced writers (`w=16–32`) exceed the 8 CPU hardware threads (`MW_ADMIT=0`), Pure-Go's `GOMAXPROCS` scheduler avoids OS-thread lock contention (`15,349` vs. `4,931 tx/s` on `DisjointUpdate` and `14,157` vs. `4,585 tx/s` on `ReadModifyWriteTx` at `w=16`).

**Automatic `BEGIN CONCURRENT` on HC-Tree:** Both Pure-Go and CGO drivers automatically detect HC-Tree databases and execute write transactions and autocommit writes with `BEGIN CONCURRENT` even when `_txlock=concurrent` is omitted from the DSN — sustaining ~`12,038 tx/s` (`CGO_ENABLED=1`) and ~`12,383 tx/s` (`CGO_ENABLED=0`) on 16-writer `BatchInsert20` (vs. ~`2,155 tx/s` with plain `BEGIN`).

### Feature and compatibility matrix

| Capability | WAL | Multiwriter (`vfs=multiwriter`) | HC-Tree (`hctree=1`) |
|---|---|---|---|
| **Build / Platform Support** | All platforms (`CGO_ENABLED=0` & `1`) | `CGO_ENABLED=1` (Linux, macOS, Windows, BSD) & `CGO_ENABLED=0` (`linux`, `darwin`, `windows` on `amd64`/`arm64`) | Linux & macOS (`CGO_ENABLED=0` & `1`; POSIX only) |
| **Concurrent Writers** | No (serialized write lock) | Yes (page-level MVCC + row rebase) | Yes (row & key-range MVCC) |
| **Crash / Power-Loss Recovery** | Yes (`-wal` replay) | Yes (`-mw` log replay; `_sync=FULL` group commit) | **No** (unclean OS/process crash can corrupt local DB) |
| **Database Download** (`GET /download`, `GET /databases/{id}`) | Yes | Yes (must run on a non-writing connection) | Yes (exports standard SQLite DB via `VACUUM INTO`) |
| **JetStream Snapshots** (`--snapshot-interval`, `/snapshot`, `--from-latest-snapshot`) | Yes | Yes | Yes (via `VACUUM INTO`) |
| **In-Memory Mode (`-m` / `--memory`)** | Yes (`vfs=memdb`) | No (`vfs=memdb` overrides VFS) | No |
| **Multi-Process File Access** | Yes | Yes (requires `mw_mp=1`) | **No** (single OS process only) |
| **Standard `sqlite3` File Format** | Yes | Yes (after clean close / compaction) | **No** (`Hctree database` header + `-pagemap` sidecars) |
| **`VACUUM` Support** | Yes\* | Yes\* | `VACUUM INTO` only (`VACUUM` is a no-op) |
| **Synchronous Commit-Hook Replication** | Yes | Unsafe (use `--async-replication` or `2pcPeers`) | Unsafe (use `--async-replication` or `2pcPeers`) |

*\*When `--async-replication` or 2PC is enabled, `VACUUM` must be executed with `?local=true` so HA does not wrap it in a transaction.*

### Engine-specific limitations

#### 1. WAL limitations

- **Single-writer bottleneck & tail latency**: Only one writer can hold the WAL lock at a time. At 16–32 concurrent writers, queuing inflates p99 commit latency to `53–104ms` under `_sync=NORMAL` and `1.0–2.6s` under `_sync=FULL`.
- **Read-to-write transaction upgrades fail immediately without `_txlock=immediate`**: A deferred transaction (`BEGIN`) that reads and later attempts to write fails immediately with `SQLITE_BUSY` (ignoring `busy_timeout`) if another writer committed since its snapshot began, and HA does not auto-retry `SQLITE_BUSY` on non-multiwriter/non-hctree DSNs.
- **Local filesystem required**: WAL shared-memory (`-shm`) requires a local filesystem supporting POSIX/Windows file locking and `mmap` (do not place databases on NFS/SMB).

#### 2. Multiwriter limitations

- **32-bit Pure-Go targets unsupported**: `CGO_ENABLED=1` builds (including the official Docker image) bundle `sqlite-hctree-multiwriter/cgo`, and `CGO_ENABLED=0` builds bundle `sqlite-hctree-multiwriter/ccgo` on `linux`, `darwin`, and `windows` (`amd64`/`arm64`). Pure-Go `386` builds do not include the `multiwriter` VFS.
- **OS-thread contention when oversubscribed under `_sync=NORMAL` in CGO**: In `CGO_ENABLED=1` builds (`MW_ADMIT=0`), each active CGo writer runs on an OS thread; when concurrent un-paced writers on disjoint pages significantly exceed CPU hardware threads under `_sync=NORMAL`, lock contention lowers throughput compared to `w <= CPU threads`, `_sync=FULL` group commit, `mw_rebase=1` shared-page batching, or Pure-Go (`CGO_ENABLED=0`).
- **Requires `--async-replication` or 2PC for cluster replication**: Using default synchronous commit-hook replication with `vfs=multiwriter` can publish changesets for transactions that subsequently fail page validation with `SQLITE_BUSY_SNAPSHOT`.
- **`mw_rebase=1` only applies to write-only point statements**: Transactions that run `SELECT`/`WITH`/`VALUES`, table scans, joins, subqueries, triggers, virtual tables, DDL, `AUTOINCREMENT`, `REPLACE`, rolled-back savepoints, or modify the same row twice cannot be rebased and fall back to page-level validation and full transaction retry.
- **2-second DDL pause under concurrent writes**: Any DDL statement (`CREATE`, `ALTER`, `DROP`, including HA's one-time lazy `ha_outbox` creation on first replicated write) waits up to `2s` for active write transactions on other connections to finish.
- **Engine & resource constraints**:
  - Requires `journal_mode=WAL`, `locking_mode=NORMAL`, and `auto_vacuum=NONE`; `PRAGMA page_size` on a new database is ignored; local filesystem only.
  - While open, `<db>-mw*` log/segment files contain uncompacted commits — do not copy or inspect the raw database file with external tools unless opened via multiwriter (`mw_mp=1`) or backed up via HA's `/download` endpoint.
  - Speculative visibility (`mw_spec=1`, default on) lets dependent writers read installed commits before their group `fsync` finishes; a commit is never acknowledged before it is durable on disk, though an unacknowledged writer may transiently observe rows lost on power failure (set `mw_spec=0` to disable).
  - Read validation does not cover page 1 header reads or cross-file `ATTACH` atomicity. Long-lived open read transactions hold back GC of old page versions, large transactions require 2–3x their size in RAM, and falling behind on compaction can return `SQLITE_FULL`.

#### 3. HC-Tree limitations

- **Experimental prototype — no crash or power-loss recovery**: HC-Tree does not maintain a crash-recovery WAL/rollback journal on disk. An OS crash, `SIGKILL`, or power outage can corrupt the local database (`<db>`, `<db>-pagemap`, `<db>-log-*`). Use HC-Tree only when NATS JetStream cluster replication can rebuild or replace a failed node.
- **Backups & snapshots use `VACUUM INTO`**: SQLite's Online Backup API (`sqlite3_backup_*`) and `sqlite3_serialize()` do **not** work on HC-Tree databases. `GET /download`, `GET /databases/{id}`, `POST /snapshot`, and `--snapshot-interval` export HC-Tree databases as standard single-file SQLite databases via `VACUUM INTO`, and `--from-latest-snapshot` automatically converts the downloaded snapshot back into HC-Tree format when `hctree=1` is set on the DSN.
- **Format conversion & `BEGIN CONCURRENT`**: Opening an existing stock SQLite file (or restoring a snapshot / preload file) with `hctree=1` stages a `VACUUM INTO 'file:...?hctree=1'` conversion before replacing the database files on disk; reopening an existing HC-Tree database (where `<db>-pagemap` already exists) preserves HC-Tree mode even without `hctree=1`. Write transactions and autocommit writes automatically execute `BEGIN CONCURRENT` unless overridden by an explicit `_txlock` mode.
- **Requires `--async-replication` or 2PC for cluster replication**: Same commit-hook ordering constraint as multiwriter on `SQLITE_BUSY_SNAPSHOT` validation failures.
- **Single-process & POSIX-only**: All connections to an HC-Tree database must reside in the **same OS process** (no external CLI/worker process sharing, and stock `sqlite3` tools cannot read the `Hctree database` file format). Supported on POSIX systems (Linux/macOS) only — not supported on Windows.
- **SQL & memory constraints**: In-place `VACUUM` is a no-op (`VACUUM INTO` is supported), `PRAGMA locking_mode` is a no-op, and `BEGIN EXCLUSIVE` behaves like plain `BEGIN`. A transaction cannot commit while an unfinalized `SELECT` cursor is open on the same connection. Very large transactions that exceed available RAM (e.g., large `CREATE INDEX` builds) are inefficient, and any DDL statement fails validation if another client writes concurrently.

## Known limitations and unsupported features

HA speaks SQLite SQL. MySQL and PostgreSQL wire compatibility lets compatible clients connect; it does not provide those databases' SQL dialects or feature sets.

- MySQL- and PostgreSQL-specific SQL functions are not supported unless SQLite provides an equivalent.
- Tables declared `WITHOUT ROWID` are not replicated.
- Replication does not emit changes for conflicting rows removed by `ON CONFLICT REPLACE`.
- `CREATE IF NOT EXISTS` and `DROP IF EXISTS` are idempotent for replicated DDL. `ALTER TABLE` replication is less predictable, so validate schema changes across the full cluster before relying on them.
- MySQL's deprecated `COM_FIELD_LIST` protocol command is not supported.
- Undo operations reverse data changes, not schema changes such as `CREATE`, `ALTER`, or `DROP`.
- Leaderless writes to multiple nodes can conflict; default last-writer-wins behavior may not fit every application.
- 2PC requires all participating peers to be configured and reachable for coordination. If commit confirmation is interrupted after the local decision is durable, the operation can remain pending until recovery completes.
- See [Engine-specific limitations](#engine-specific-limitations) for WAL, Multiwriter, and HC-Tree storage constraints.

For workloads that need database-specific behavior, verify each SQL statement and client feature against SQLite and the relevant wire-protocol compatibility before deploying.

## Installation

### Pre-built binaries and source install

Download the latest release from [Downloads](/ha/downloads/) or [GitHub Releases](https://github.com/litesql/ha/releases/latest), or install from source with Go 1.27+:

```sh
go install github.com/litesql/ha@latest
```

> **Note (Release Binaries vs. Docker Image)**:
> - **Pre-built release binaries** are compiled with `CGO_ENABLED=0` (using the pure-Go SQLite driver). They are self-contained and portable, use `_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)` DSN options by default, include the built-in `multiwriter` VFS on `linux`, `darwin`, and `windows` (`amd64`/`arm64`), support `hctree=1` on POSIX platforms, and do **not** support loading dynamic SQLite C extensions (`--extensions`).
> - **Official Docker images** (`ghcr.io/litesql/ha`) and source builds with `CGO_ENABLED=1` use the CGO SQLite driver (`go-sqlite3-hctree`), use `_timeout=5000&_journal=WAL&_sync=NORMAL` DSN options by default, include the built-in `multiwriter` VFS (`sqlite-hctree-multiwriter/cgo`), and support `hctree=1` as well as dynamic SQLite extensions via `--extensions`.

### Install with Docker

Run with persistent storage mounted at `/data` (used for NATS JetStream state by default and for database files when `HA_CREATE_DB_DIR=/data` is set):

```sh
docker run --name node1 \
  -e HA_CREATE_DB_DIR=/data -v ha-data:/data \
  -p 5432:5432 -p 8080:8080 -p 4222:4222 \
  ghcr.io/litesql/ha:latest
```

For quick ephemeral testing in memory, set `-e HA_MEMORY=true` instead. Additional CLI flags can also be passed via `HA_ARGS` or command arguments. For complete multi-node setups, use the Compose files under `examples/`.

### Install with Helm

```sh
helm repo add litesql https://litesql.github.io/helm-charts
helm repo update
helm install ha litesql/ha
```

See the [litesql Helm charts repository](https://litesql.github.io/helm-charts) for chart configuration.

## Clients and protocols

### HA command-line client

Connect to a running node (supports `--token` when authentication is enabled):

```sh
ha -r http://localhost:8080
```

The client accepts SQL and these additional commands:

| Command | Description |
|---|---|
| `SHOW DATABASES;` | List loaded databases |
| `CREATE DATABASE <dsn>;` | Create a database |
| `DROP DATABASE <id>;` | Drop a database |
| `SET DATABASE TO <id>;` | Select a database for subsequent commands (`SET DATABASE = <id>;` is also accepted) |
| `UNSET DATABASE;` | Return to the default database |
| `EXIT;` | Quit the client |

### PostgreSQL and MySQL wire protocols

Enable a wire server with `--pg-port` or `--mysql-port`, then connect with a compatible client:

```sh
PGPASSWORD=ha psql -h localhost -U ha -p 5432
mysql -h localhost --port 3306 -u ha
```

Queries are executed by SQLite. Protocol support is intended for client interoperability, not as a drop-in replacement for PostgreSQL or MySQL; see [Known limitations](#known-limitations-and-unsupported-features).

For GUI access, use the [JDBC HA driver](https://github.com/litesql/jdbc-ha). Go applications can use the [go-ha `database/sql` driver](https://github.com/litesql/go-ha).

### Local replicas

- Use the [go-ha `database/sql` driver](https://github.com/litesql/go-ha) to create embedded read/write replicas for Go applications.
- Use the [ha-sync SQLite extension](https://github.com/litesql/ha-sync) to create local read-only replicas from a remote HA database.

## HTTP API

The OpenAPI description is available at `http://localhost:8080/openapi.yaml`; interactive API documentation is available at `http://localhost:8080/docs`. The [gRPC API and client SDKs](https://buf.build/litesql/sqlite-ha/sdks/main:grpc) are also served on the same port.

When `--token` is configured, pass `Authorization: Bearer <token>` on HTTP, gRPC, and MCP requests (`/healthz`, `/readyz`, `/openapi.yaml`, and `/docs` remain unauthenticated).

Common HTTP endpoints include:

| Method and path | Purpose |
|---|---|
| `GET /healthz` | Liveness health check |
| `GET /readyz` | Readiness check (verifies default database and proxied replication health) |
| `GET /databases` | List loaded databases |
| `POST /databases` | Create a database (`--create-db-dir` or `-m` required) |
| `DELETE /databases/{id}` | Drop a database and remove its files |
| `POST /query` | Execute SQL against the default database (`?local=true` forces local execution) |
| `POST /databases/{id}` | Execute SQL against a selected database (`?local=true` forces local execution) |
| `GET /download`, `GET /databases/{id}` | Download a database backup (default or selected database) |
| `POST /snapshot`, `POST /databases/{id}/snapshot` | Create a JetStream snapshot |
| `GET /snapshot`, `GET /databases/{id}/snapshot` | Download the latest JetStream snapshot |
| `GET /replications`, `GET /databases/{id}/replications` | List replication consumers |
| `GET /replications/{name}`, `GET /databases/{id}/replications/{name}` | Get replication consumer status |
| `DELETE /replications/{name}`, `DELETE /databases/{id}/replications/{name}` | Remove a replication consumer |
| `GET /history/{param}`, `GET /databases/{id}/history/{param}` | Read transaction history by sequence or duration |
| `POST /undo/{param}`, `/undoe/{param}`, `/undot/{param}` | Undo transactions on the default database (also available under `/databases/{id}/...`) |
| `POST /mcp` | Streamable HTTP Model Context Protocol (MCP) endpoint |

### Execute a parameterized query

```sh
curl -H 'Content-Type: application/json' -d '{
  "sql": "INSERT INTO users(name) VALUES(:name)",
  "params": {"name": "HA user"}
}' http://localhost:8080/query
```

### Execute multiple statements in one transaction

Send an array of SQL statements to `/query` (or `/databases/{id}`); HA executes the commands atomically in a single transaction:

```sh
curl -H 'Content-Type: application/json' -d '[
  {"sql":"INSERT INTO users(name) VALUES(:name)","params":{"name":"temporary"}},
  {"sql":"DELETE FROM users WHERE name = :name","params":{"name":"temporary"}},
  {"sql":"SELECT * FROM users"}
]' http://localhost:8080/query
```

### MCP endpoint

HA exposes a streamable HTTP MCP endpoint at `/mcp` with the following tools:

- `databases`: list loaded database identifiers.
- `schema`: inspect tables, views, indexes, and triggers in a database.
- `query`: execute a query against a selected database, optionally with parameters.
- `history`: retrieve committed transaction history by sequence or duration.
- `undo`: undo transactions by sequence or duration (with optional `none`, `entity`, or `transaction` filter).

## Replication and CDC

HA uses NATS JetStream for HA-to-HA replication. It can use an embedded NATS server or connect to an external server with `--replication-url`. JetStream delivers at least once; replicated DML is designed to be idempotent. DDL replication is enabled by default and can be disabled with `--disable-ddl-sync`. To run a standalone node without publishing or subscribing to replication streams, pass `--disable-replication`.

The change-data-capture messages contain a node name, a list of row changes, and a timestamp. A row change includes the database and table names, column names, operation, and old/new row identifiers and values where applicable.

Replication can be configured with a delivery policy (`--replication-policy`), stream name (`--replication-stream`), stream retention age (`--replication-max-age`), publisher timeout (`--replication-timeout`), JetStream replica count (`--replicas`), and row identification strategy (`--row-identify`: `pk`, `rowid`, or `full`). `--async-replication` persists changesets into a transactional SQLite outbox (`ha_outbox`) and publishes them asynchronously (required when replicating `vfs=multiwriter` or `hctree=1` databases without 2PC).

### Conflict handling

In leaderless clusters, concurrent writes can be resolved using built-in strategies via `--conflict-resolution` (used when `--interceptor` is unset):

- `lww`: Last-writer-wins conflict resolution across nodes.
- `column:<column>`: Column-based last-writer-wins using the specified timestamp/version column.

For custom application logic or filtering, pass `-i` / `--interceptor` to load a Go script implementing custom change-set behavior. See the [interceptor example](https://github.com/litesql/ha/blob/main/internal/interceptor/testdata/ignore_alter_table_errors.go).

### Snapshots and recovery

Use `--snapshot-interval` to publish periodic snapshots to the NATS JetStream Object Store, and `--from-latest-snapshot` to load the latest available snapshot at startup. Snapshots support initialization and recovery; they do not replace persistent backups or operational testing of restore procedures.

## Observability

Pass `--observability` (or `HA_OBSERVABILITY=true`) to export OpenTelemetry metrics, logs, and traces over OTLP/HTTP (configured via standard `OTEL_EXPORTER_OTLP_*` environment variables). Telemetry includes cluster readiness and leadership, embedded NATS state, replication sequences/lag/changesets, snapshots, SQLite operation durations and backup sizes, plus incoming/outgoing HTTP and Connect/gRPC RPC spans and metrics.

Ready-to-run Grafana, Prometheus, Loki, Tempo, and OpenTelemetry Collector stacks are available in the [observability example](https://github.com/litesql/ha/tree/main/examples/observability) and [2PC observability example](https://github.com/litesql/ha/tree/main/examples/observability-2pc).

## Proxy and source replication

![HA Proxy Architecture](https://github.com/litesql/ha/blob/main/ha_proxy.png?raw=true)

HA can keep a local SQLite copy of an external data source and, depending on configuration, proxy queries or redirect writes to that source.

### MySQL source

Set `--mysql-proxied` to the source MySQL DSN. `--mysql-include` and `--mysql-exclude` filter replicated tables. `--mysql-dump-bin`, `--mysql-dump-db`, and `--mysql-dump-include` configure optional initial data import with `mysqldump`; `--mysql-proxy-id` identifies the replication connection.

### PostgreSQL source

Set `--pg-proxied` to the source PostgreSQL DSN. Configure logical replication with `--pg-publication` and `--pg-slot`; the source must be set up for PostgreSQL logical replication.

### Debezium sink

Set `--debezium-brokers`, `--debezium-group`, and `--debezium-topics` to consume Debezium change events from Kafka. Set `--debezium-source-dsn` if writes should be redirected to a source database. Supported source DSN drivers include MySQL/MariaDB, Oracle, PostgreSQL, and SQL Server.

Use `--proxy-local` to choose the local SQLite file, `--proxy-use-schema` to create local tables from source schema, `--proxy-disable-redirect` to keep query execution local, and `--proxy-read-your-writes` to enable read-your-writes behavior for proxied queries.

Examples: [PostgreSQL](https://github.com/litesql/ha/tree/main/examples/proxy-postgresql), [MySQL](https://github.com/litesql/ha/tree/main/examples/proxy-mysql), and [Oracle via Debezium](https://github.com/litesql/ha/tree/main/examples/proxy-oracle-debezium).

## Cross-database queries

Query across multiple SQLite databases loaded on the same HA node without `ATTACH DATABASE`. Use the `/*+ db=<regex> */` SQL hint to choose participating database IDs:

```sql
SELECT id, name /*+ db=.* */ FROM users;
SELECT id, name /*+ db=users_.* */ FROM users;
```

Find database IDs with `SHOW DATABASES;`. This feature selects databases on one node; it is not a distributed join across remote HA nodes.

## Transaction history and undo

Read recent transaction history by sequence or age:

```sql
HISTORY 100;
HISTORY '5m';
```

Undo commands accept a sequence number (`0` reverts the last transaction) or a time duration:

| Command | Behavior |
|---|---|
| `UNDO n` | Revert transactions from sequence `n` onward |
| `UNDOE n` | Revert entity modifications from sequence `n` onward |
| `UNDOT n` | Revert transactions affecting entities modified by sequence `n` |

For example: `UNDO 0;`, `UNDO 150;`, `UNDO '10m';`, `UNDOE 200;`, or `UNDOT 250;`. Undo does not restore schema changes.

## Configuration

Run `ha --help` for current command-line options. Most options can also be set through the corresponding `HA_...` environment variable or a config file. Database-specific options such as `2pcPeers`, `2pcTimeout`, `vfs=multiwriter`, and `hctree=1` are SQLite DSN query parameters (configurable per database or globally via `--db-params`).

| Flag | Environment variable | Default | Description |
|---|---|---:|---|
| `-n`, `--name` | `HA_NAME` | hostname | Node name |
| `-p`, `--port` | `HA_PORT` | `8080` | HTTP and gRPC server port |
| `-r`, `--remote` | `HA_REMOTE` | unset | Remote HA server URL for interactive CLI client mode |
| `--token` | `HA_TOKEN` | unset | API and gRPC authentication token |
| `--log-level` | `HA_LOG_LEVEL` | `info` | Log level: `info`, `warn`, `error`, or `debug` |
| `-m`, `--memory` | `HA_MEMORY` | `false` | Store the database in memory |
| `--db-params` | `HA_DB_PARAMS` | build-dependent | SQLite parameters appended to database DSNs unless already present |
| `--create-db-dir` | `HA_CREATE_DB_DIR` | unset | Directory scanned at startup and used for newly created database files |
| `-c`, `--config` | `HA_CONFIG` | unset | Optional plain-text config file |
| `--version` | `HA_VERSION` | `false` | Print version information and exit |
| `--concurrent-queries` | `HA_CONCURRENT_QUERIES` | `50` | Maximum concurrent SQLite connections/queries per database |
| `--extensions` | `HA_EXTENSIONS` | unset | Comma-separated SQLite extensions to load (`CGO_ENABLED=1` builds only) |
| `--observability` | `HA_OBSERVABILITY` | `false` | Export OpenTelemetry metrics, logs, and traces over OTLP/HTTP |
| `--from-latest-snapshot` | `HA_FROM_LATEST_SNAPSHOT` | `false` | Load the latest available JetStream snapshot at startup |
| `--snapshot-interval` | `HA_SNAPSHOT_INTERVAL` | `0` | Automatic snapshot interval; `0` disables snapshots |
| `--disable-ddl-sync` | `HA_DISABLE_DDL_SYNC` | `false` | Disable publishing DDL commands |
| `--disable-replication` | `HA_DISABLE_REPLICATION` | `false` | Disable replication publisher and subscriber |
| `--async-replication` | `HA_ASYNC_REPLICATION` | `false` | Publish replication messages asynchronously via transactional outbox |
| `--replication-url` | `HA_REPLICATION_URL` | unset | External NATS URL; otherwise use embedded NATS |
| `--replication-stream` | `HA_REPLICATION_STREAM` | `ha_replication` | JetStream replication stream name |
| `--replication-policy` | `HA_REPLICATION_POLICY` | default | Subscriber delivery policy (`all`, `last`, `new`, `by_start_sequence=X`, `by_start_time=X`) |
| `--replication-timeout` | `HA_REPLICATION_TIMEOUT` | `15s` | Replication publisher timeout |
| `--replication-max-age` | `HA_REPLICATION_MAX_AGE` | `24h` | Maximum replication message age |
| `--replicas` | `HA_REPLICAS` | `1` | JetStream replicas for stream and object store (`1` to `5`) |
| `--row-identify` | `HA_ROW_IDENTIFY` | `pk` | Row identification strategy: `pk`, `rowid`, or `full` |
| `--conflict-resolution` | `HA_CONFLICT_RESOLUTION` | unset | Built-in conflict resolution strategy (used when `--interceptor` is empty): `lww` or `column:<column>` |
| `-i`, `--interceptor` | `HA_INTERCEPTOR` | unset | Path to a Go script for custom replication behavior |
| `--leader-addr` | `HA_LEADER_ADDR` | unset | Local target address when elected leader; enables leader election |
| `--leader-static` | `HA_LEADER_STATIC` | unset | Fixed remote leader address; disables election |
| `--grpc-insecure` | `HA_GRPC_INSECURE` | `false` | Use plaintext gRPC for leader messages; trusted networks only |
| `--nats-port` | `HA_NATS_PORT` | `4222` | Embedded NATS port; `0` disables the embedded server |
| `--nats-store-dir` | `HA_NATS_STORE_DIR` | unset | Embedded NATS storage directory |
| `--nats-user` | `HA_NATS_USER` | unset | Embedded NATS username |
| `--nats-pass` | `HA_NATS_PASS` | unset | Embedded NATS password |
| `--nats-config` | `HA_NATS_CONFIG` | unset | Embedded NATS configuration file |
| `--nats-logs` | `HA_NATS_LOGS` | `false` | Enable embedded NATS logs |
| `--pg-port` | `HA_PG_PORT` | `0` | PostgreSQL wire-protocol port; `0` disables it |
| `--pg-user` | `HA_PG_USER` | `ha` | PostgreSQL wire-protocol username |
| `--pg-pass` | `HA_PG_PASS` | `ha` | PostgreSQL wire-protocol password |
| `--pg-cert` | `HA_PG_CERT` | unset | PostgreSQL server TLS certificate |
| `--pg-key` | `HA_PG_KEY` | unset | PostgreSQL server TLS key |
| `--mysql-port` | `HA_MYSQL_PORT` | `0` | MySQL wire-protocol port; `0` disables it |
| `--mysql-user` | `HA_MYSQL_USER` | `ha` | MySQL wire-protocol username |
| `--mysql-pass` | `HA_MYSQL_PASS` | unset | MySQL wire-protocol password |
| `--pg-proxied` | `HA_PG_PROXIED` | unset | PostgreSQL source DSN |
| `--pg-publication` | `HA_PG_PUBLICATION` | `ha_publication` | Source logical-replication publication |
| `--pg-slot` | `HA_PG_SLOT` | `ha_slot` | Source logical-replication slot |
| `--mysql-proxied` | `HA_MYSQL_PROXIED` | unset | MySQL source DSN |
| `--mysql-include` | `HA_MYSQL_INCLUDE` | `^db.*` | Table include regexp; empty includes all |
| `--mysql-exclude` | `HA_MYSQL_EXCLUDE` | unset | Table exclude regexp |
| `--mysql-dump-bin` | `HA_MYSQL_DUMP_BIN` | unset | `mysqldump` executable path |
| `--mysql-dump-db` | `HA_MYSQL_DUMP_DB` | unset | Database name used by `mysqldump` |
| `--mysql-dump-include` | `HA_MYSQL_DUMP_INCLUDE` | unset | Table filter passed to `mysqldump` |
| `--mysql-proxy-id` | `HA_MYSQL_PROXY_ID` | `sqlite-ha` | MySQL replication metadata identifier |
| `--proxy-local` | `HA_PROXY_LOCAL` | `ha.db` | Local SQLite proxy file |
| `--proxy-use-schema` | `HA_PROXY_USE_SCHEMA` | `false` | Create local tables using source schema |
| `--proxy-disable-redirect` | `HA_PROXY_DISABLE_REDIRECT` | `false` | Execute queries on local SQLite instead of redirecting |
| `--proxy-read-your-writes` | `HA_PROXY_READ_YOUR_WRITES` | `false` | Enable read-your-writes behavior for proxied queries |
| `--debezium-brokers` | `HA_DEBEZIUM_BROKERS` | unset | Comma-separated Kafka brokers |
| `--debezium-group` | `HA_DEBEZIUM_GROUP` | unset | Kafka consumer group |
| `--debezium-topics` | `HA_DEBEZIUM_TOPICS` | unset | Kafka topics to consume |
| `--debezium-source-dsn` | `HA_DEBEZIUM_SOURCE_DSN` | unset | Source DSN for redirected writes |

Replication delivery policy values include `all`, `last`, `new`, `by_start_sequence=X`, and `by_start_time=X`. See [Synchronous two-phase commit (2PC)](#synchronous-two-phase-commit-2pc) for peer-list DSN syntax and [Storage engine configurations and benchmarks](#storage-engine-configurations-and-benchmarks) for `multiwriter` and `hctree` DSN parameters.

## More information

- [Source repository](https://github.com/litesql/ha)
- [gRPC API and SDKs](https://buf.build/litesql/sqlite-ha/sdks/main:grpc)
- [go-ha `database/sql` driver](https://github.com/litesql/go-ha)
- [JDBC HA driver](https://github.com/litesql/jdbc-ha)
- [ha-sync SQLite extension](https://github.com/litesql/ha-sync)
- [Leaderless cluster example](https://github.com/litesql/ha/tree/main/examples/leaderless)
- [Leader-based cluster example](https://github.com/litesql/ha/tree/main/examples/leader-based)
- [2PC cluster example](https://github.com/litesql/ha/tree/main/examples/2pc)
- [Observability example](https://github.com/litesql/ha/tree/main/examples/observability)
- [2PC observability example](https://github.com/litesql/ha/tree/main/examples/observability-2pc)
- [PostgreSQL proxy example](https://github.com/litesql/ha/tree/main/examples/proxy-postgresql)
- [MySQL proxy example](https://github.com/litesql/ha/tree/main/examples/proxy-mysql)
- [Oracle Debezium example](https://github.com/litesql/ha/tree/main/examples/proxy-oracle-debezium)
