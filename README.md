# HA - Highly Available SQLite Cluster

[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![Go Version](https://img.shields.io/badge/Go-1.27+-blue.svg)](https://golang.org/)

![HA Architecture](ha.png)

HA is a highly available SQLite cluster powered by an embedded NATS JetStream server. It provides distributed SQLite databases with replication, supporting multiple protocols for seamless integration.

## Table of Contents

- [Features](#features)
- [Installation](#installation)
- [Quick Start](#quick-start)
- [Configuration](#configuration)
- [Storage Engine Configurations & Benchmarks](#storage-engine-configurations--benchmarks)
  - [Best Approaches (Decision Guide)](#best-approaches-decision-guide)
  - [How to Configure Each Engine](#how-to-configure-each-engine)
  - [Benchmark Results](#benchmark-results)
  - [Limitations by Configuration](#limitations-by-configuration)
- [Usage](#usage)
- [API Documentation](#api-documentation)
- [Contributing](#contributing)
- [License](#license)

## Features

- 🔌 **Multiple Protocols**: Connect via HTTP API, [gRPC API](https://buf.build/litesql/sqlite-ha/sdks/main:grpc), [database/sql Go driver](https://github.com/litesql/go-ha), [JDBC driver](https://github.com/litesql/jdbc-ha), MySQL Wire Protocol, or PostgreSQL Wire Protocol
- 🔁 **Replication**: Use embedded or external NATS server for data replication
- 📝 **Read/Write Replicas**: Create live local read/write replicas with [go-ha database/sql driver](https://github.com/litesql/go-ha)
- 📚 **Read Replicas**: Create live local read replicas with [ha-sync SQLite extension](https://github.com/litesql/ha-sync)
- 🔄 **Change Data Capture (CDC)**: Supports CDC for real-time data streaming
- 🔌 **Proxy**: Proxy and replicate PostgreSQL or MySQL databases to the edge
- ⚙️ **Cluster Modes**: Configure a two-phase commit (2PC), leader-based or leaderless clusters with custom conflict resolution strategies
- 📚 **Cross-Shard Queries**: Execute queries across shards using SQL hints like `/*+ db=DSN */`
- 🔄 **Transaction Undo**: Supports undo operations on committed transactions, allowing rollback to previous states
- 📖 **Full Documentation**: [https://litesql.github.io/ha/](https://litesql.github.io/ha/)

## Installation

### Pre-built Binaries

Download the latest release from [GitHub Releases](https://github.com/litesql/ha/releases/latest).

> **Note (Release Binaries vs. Docker Image)**:
> - **Pre-built release binaries** are compiled with `CGO_ENABLED=0` (using the pure-Go SQLite driver). They are self-contained and portable, use `_pragma=...` DSN options by default, include the built-in `multiwriter` VFS on `linux/amd64` and `windows/amd64`, support `hctree=1` on POSIX platforms, and do **not** support loading dynamic SQLite C extensions (`--extensions`).
> - **Official Docker images** (`ghcr.io/litesql/ha`) and source builds with `CGO_ENABLED=1` use the CGO SQLite driver (`go-sqlite3-hctree`), use `_timeout=5000&_journal=WAL&_sync=NORMAL` DSN options by default, support `hctree=1` and dynamic SQLite extensions via `--extensions`, and do **not** bundle the pure-Go `multiwriter` VFS.

### Build from Source

Ensure you have Go 1.27+ installed.

```bash
go install github.com/litesql/ha@latest
```

### Docker

Using a docker image:

```bash
docker run --name node1 \
-e HA_CREATE_DB_DIR=/data -v ha-data:/data \
-p 5432:5432 -p 8080:8080 -p 4222:4222 \
ghcr.io/litesql/ha:latest
```

- Set up a volume at /data to store the NATS streams state and database files.

### Deploy on Kubernetes using Helm

- Add [litesql helm charts repository](https://litesql.github.io/helm-charts) to Helm:

```sh
helm repo add litesql https://litesql.github.io/helm-charts
```

- Update the chart repository:

```sh
helm repo update
```

- Deploy ha to kubernetes:

```sh
helm install ha litesql/ha
```

- Visit [litesql helm charts repository](https://litesql.github.io/helm-charts) to customize the installation;


## Quick Start

### 1. Start the First HA Instance

```bash
mkdir db1
ha -n node1 --pg-port 5432 --mysql-port 3306 "file:db1/mydatabase.db"
```

This starts:
- Embedded NATS server on port 4222
- MySQL Wire Protocol server on port 3306
- PostgreSQL Wire Protocol server on port 5432
- HTTP/gRPC API server on port 8080

### 2. Start a Second HA Instance

```bash
mkdir db2
ha -n node2 --nats-port 0 -p 8081 --pg-port 5433 --mysql-port 3307 --replication-url nats://localhost:4222 "file:db2/mydatabase.db"
```

This starts:
- PostgreSQL Wire Protocol server on port 5433
- MySQL Wire Protocol server on port 3307
- HTTP/gRPC API server on port 8081

It connects to the first instance's NATS server for replication.

### 3. Connect and Test

Create a table and insert data:

```bash
ha -r http://localhost:8080
CREATE TABLE users(ID INTEGER PRIMARY KEY, name TEXT);
INSERT INTO users(name) VALUES('HA user');
```

Verify replication by connecting to the second instance and querying the data.

```bash
ha -r http://localhost:8081
SELECT * FROM users;
```

## Configuration

HA supports various command-line flags for configuration. Run `./ha --help` for a complete list.

Key options:
- `-n, --name`: Node name
- `-p, --port`: HTTP API port (default: 8080)
- `--pg-port`: PostgreSQL Wire Protocol port
- `--mysql-port`: MySQL Wire Protocol port
- `--nats-port`: NATS server port (0 to disable embedded server)
- `--replication-url`: NATS server URL for replication

For advanced configuration, see the [full documentation](https://litesql.github.io/ha/#9).

## Storage Engine Configurations & Benchmarks

HA supports three SQLite storage/concurrency configurations per database DSN (or globally via `--db-params`):

1. **WAL (Stock SQLite Write-Ahead Logging)** — default single-writer, multi-reader engine.
2. **Multiwriter (`vfs=multiwriter`)** — snapshot-isolated multi-writer VFS with per-writer private WALs, row-level rebase (`mw_rebase=1`), and group commit.
3. **HC-Tree (`hctree=1`)** — high-concurrency optimistic row/key-range MVCC B-tree backend (`BEGIN CONCURRENT`).

### Best Approaches (Decision Guide)

| Workload / Requirement | Recommended Engine | Key Settings & Why |
|---|---|---|
| **General purpose, read-heavy, single/low writer concurrency, or in-memory (`-m`)** | **WAL** (`CGO_ENABLED=1` preferred) | Add `_txlock=immediate` to avoid read-to-write upgrade deadlocks. Full SQLite compatibility (`GET /download`, `--snapshot-interval`, `VACUUM`, crash recovery, all OS/architectures). |
| **Concurrent writers needing on-disk crash durability (`_sync=FULL` / `NORMAL`), low p99 tail latency, and online backups** | **Multiwriter** (`CGO_ENABLED=0` on `linux/amd64` or `windows/amd64`) | Use `vfs=multiwriter&mw_rebase=1&_txlock=immediate` + `--async-replication`. Delivers **up to 26.8x higher throughput** and **~400x lower p99 latency** than WAL under `_sync=FULL` via group commit, and **6x–19x lower p99 latency** under `_sync=NORMAL`. |
| **Maximum concurrent write & read-modify-write throughput where cluster replication provides durability** | **HC-Tree** (`CGO_ENABLED=1` for peak speed; also `CGO_ENABLED=0` on POSIX) | Pair `hctree=1` with `--async-replication` (`BEGIN CONCURRENT` is used automatically; `_txlock=concurrent` may also be set explicitly). Scales across CPU cores with row/key-range validation (**2.3x–5.9x faster** than WAL across concurrent updates, batch inserts, and `SELECT`+`UPDATE` transactions). |

**Cross-cutting best practices for concurrent writes (`multiwriter` & `hctree`):**
- **Always enable `--async-replication` (or `2pcPeers`) when replicating**: SQLite invokes commit hooks *before* snapshot conflict validation completes. `--async-replication` persists changesets into an internal transactional outbox (`ha_outbox` with sharded 63-bit rowids) inside the same SQLite transaction so `SQLITE_BUSY_SNAPSHOT` rollbacks never publish aborted changesets to NATS.
- **Avoid monotonic auto-generated rowids under heavy concurrent `INSERT`s**: Omitting `INTEGER PRIMARY KEY` values or using `AUTOINCREMENT` forces every writer onto the rightmost B-tree leaf page (and `sqlite_sequence`). Supply explicit sharded, UUIDv7/random, or partitioned 64-bit keys so concurrent inserts land on distinct pages/ranges.
- **Size `--concurrent-queries` to match peak concurrency**: `--concurrent-queries` (default `50`) sets `MaxOpenConns` on the underlying `sql.DB` pool. Increase it if more than 50 clients execute concurrent transactions.
- **Run schema migrations (`DDL`) outside peak write bursts**: Both `multiwriter` and `hctree` validate schema cookies across concurrent writers; running `CREATE`/`ALTER`/`DROP` during heavy writes stalls or aborts overlapping transactions.

---

### How to Configure Each Engine

#### 1. WAL (Default)

WAL is enabled out of the box. Adding `_txlock=immediate` is recommended for write workloads so read-then-write transactions acquire the write lock up front instead of failing with `SQLITE_BUSY` mid-transaction.

```bash
# Pure-Go release binary (CGO_ENABLED=0) or CGO build (CGO_ENABLED=1 / Docker)
ha -n node1 \
  --db-params "_journal=WAL&_sync=NORMAL&_timeout=5000&_txlock=immediate" \
  "file:db1/app.db"
```

Or per database at runtime (`--create-db-dir` must be set):

```sql
CREATE DATABASE "orders.db?_journal=WAL&_sync=NORMAL&_timeout=5000&_txlock=immediate";
```

#### 2. Multiwriter (`vfs=multiwriter`)

Build with `CGO_ENABLED=0` on `linux/amd64` or `windows/amd64` (or use the pre-built GitHub Release binary for those targets), enable `--async-replication`, and pass `vfs=multiwriter&mw_rebase=1&_txlock=immediate`:

```bash
# Build pure-Go binary with built-in multiwriter VFS (linux/amd64 or windows/amd64)
CGO_ENABLED=0 go build -o ha .

# Start node with multiwriter + row-level rebase + async outbox replication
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

```bash
# CGO build (recommended for highest throughput) or Docker image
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

---

### Benchmark Results

Benchmarks were executed through HA's `internal/sqlite` engine (including HA's transaction management and busy-backoff retry path) on Linux `x86_64` (Intel Core i7-8665U, 4 cores / 8 threads, NVMe SSD `ext4`, Go 1.27.3). All runs completed with **0 errors**.

#### Pure-Go (`CGO_ENABLED=0`) — All 3 Configurations Head-to-Head

| Workload | Writers | WAL (`_txlock=immediate`) | Multiwriter (`mw_rebase=1`) | HC-Tree (`_txlock=concurrent`) | Best Gain vs. WAL |
|---|---:|---:|---:|---:|---|
| **Disjoint Updates** (10k rows, `_sync=NORMAL`) | 1 | **17,099 tx/s** (p99 0.08ms) | 8,988 tx/s (p99 0.18ms) | 13,649 tx/s (p99 0.13ms) | WAL 1.25x faster at `w=1` |
| **Disjoint Updates** (10k rows, `_sync=NORMAL`) | 4 | 17,292 tx/s (p99 3.12ms) | 24,474 tx/s\* (p99 0.39ms) | **39,275 tx/s** (p99 **0.27ms**) | **HC-Tree 2.3x** (Multiwriter 1.4x) |
| **Disjoint Updates** (10k rows, `_sync=NORMAL`) | 16 | 15,118 tx/s (p99 18.47ms) | 14,372 tx/s\* (p99 **1.62ms**) | **51,852 tx/s** (p99 4.90ms) | **HC-Tree 3.4x**; MW **11.4x lower p99** |
| **Disjoint Updates** (10k rows, `_sync=NORMAL`) | 32 | 14,205 tx/s (p99 53.47ms) | 15,193 tx/s (p99 **2.74ms**) | **54,993 tx/s** (p99 11.62ms) | **HC-Tree 3.9x**; MW **19.5x lower p99** |
| **Shared-Page Updates** (64 rows on 1 leaf page) | 4 | 16,946 tx/s (p99 3.17ms) | 14,924 tx/s (p99 0.63ms) | **43,947 tx/s** (p99 **0.26ms**) | **HC-Tree 2.6x** (**12.2x lower p99**) |
| **Shared-Page Updates** (64 rows on 1 leaf page) | 16 | 16,057 tx/s (p99 18.42ms) | 18,264 tx/s (p99 **2.79ms**) | **55,578 tx/s** (p99 4.75ms) | **HC-Tree 3.5x**; MW **6.6x lower p99** |
| **Shared-Page Updates** (64 rows on 1 leaf page) | 32 | 15,298 tx/s (p99 53.47ms) | 21,995 tx/s (p99 **3.63ms**) | **56,015 tx/s** (p99 10.03ms) | **HC-Tree 3.7x**; MW **14.7x lower p99** |
| **Read-Modify-Write Tx** (`SELECT` + `UPDATE`) | 16 | 6,717 tx/s (p99 36.20ms) | 7,198 tx/s\* (p99 10.98ms) | **38,257 tx/s** (p99 **6.75ms**) | **HC-Tree 5.7x** (**5.4x lower p99**) |
| **Read-Modify-Write Tx** (`SELECT` + `UPDATE`) | 32 | 6,646 tx/s (p99 103.75ms) | 6,266 tx/s\* (p99 26.60ms) | **38,017 tx/s** (p99 **18.96ms**) | **HC-Tree 5.7x** (**5.5x lower p99**) |
| **Batch Inserts** (20 rows/tx, sharded PKs) | 4 | 4,986 tx/s (p99 8.50ms) | 8,217 tx/s (p99 2.27ms) | **12,196 tx/s** (p99 **0.74ms**) | **HC-Tree 2.4x** (Multiwriter 1.6x) |
| **Batch Inserts** (20 rows/tx, sharded PKs) | 16 | 4,956 tx/s (p99 56.41ms) | 4,918 tx/s\* (p99 17.35ms) | **15,279 tx/s** (p99 **13.42ms**) | **HC-Tree 3.1x** (306k rows/s) |
| **Mixed 80% Read / 20% Write** | 16 | 45,268 ops/s (p99 6.20ms) | 59,010 ops/s (p99 **2.27ms**) | **89,624 ops/s** (p99 2.56ms) | **HC-Tree 2.0x** (Multiwriter 1.3x) |
| **Mixed 80% Read / 20% Write** | 32 | 47,426 ops/s (p99 11.34ms) | 58,840 ops/s (p99 **5.13ms**) | **85,946 ops/s** (p99 6.79ms) | **HC-Tree 1.8x** (Multiwriter 1.2x) |
| **Hot-Row Contention** (all writers on 4 rows) | 16 | 16,349 tx/s (p99 18.40ms) | 9,395 tx/s\* (p99 9.10ms) | **36,988 tx/s** (p99 **5.70ms**) | **HC-Tree 2.3x** (**3.2x lower p99**) |
| **Crash-Durable Updates** (`_sync=FULL`, 10k rows) | 16 | 403 tx/s (p99 1,032ms) | **2,187 tx/s** (p99 **29.23ms**) | *N/A (no crash recovery)* | **Multiwriter 5.4x** (**35x lower p99**) |
| **Crash-Durable Updates** (`_sync=FULL`, 10k rows) | 32 | 277 tx/s (p99 2,560ms) | **7,419 tx/s** (p99 **6.47ms**) | *N/A (no crash recovery)* | **Multiwriter 26.8x** (**396x lower p99**) |
| **Replicated Cluster Writes** (`--async-replication`) | 4 | 5,494 tx/s (p99 4.57ms) | 11,410 tx/s (p99 1.01ms) | **24,185 tx/s** (p99 **0.28ms**) | **HC-Tree 4.4x** (Multiwriter 2.1x) |
| **Replicated Cluster Writes** (`--async-replication`) | 16 | 5,092 tx/s (p99 78.73ms) | 9,380 tx/s (p99 **8.82ms**) | **29,771 tx/s** (p99 11.54ms) | **HC-Tree 5.8x** (Multiwriter 1.8x) |
| **Replicated Cluster Writes** (`--async-replication`) | 32 | 5,368 tx/s (p99 105.93ms) | 7,621 tx/s (p99 **19.54ms**) | **29,768 tx/s** (p99 26.85ms) | **HC-Tree 5.5x** (Multiwriter 1.4x) |

*\*Base `vfs=multiwriter` (without `mw_rebase=1`) is slightly faster when pages rarely collide or when transactions contain `SELECT` statements (`25,463 tx/s` at `w=4` disjoint updates, `7,552 tx/s` on `ReadModifyWriteTx`, `10,294 tx/s` on `HotRow4Contention`). When distinct rows share 4 KB leaf pages, enabling `mw_rebase=1` boosts throughput by **2.2x–2.6x** (`21,995` vs. `9,980 tx/s` on `SharedPageUpdate` at `w=32`, and `58,840` vs. `22,881 ops/s` on `Mixed80Read20Write` at `w=32`).*

#### CGO (`CGO_ENABLED=1` / Docker Image) — WAL vs. HC-Tree

Compiling with `CGO_ENABLED=1` removes pure-Go `libc` translation overhead and delivers the highest absolute single-node throughput:

| Workload (`CGO_ENABLED=1`) | Writers | WAL (`_txlock=immediate`) | HC-Tree (`_txlock=concurrent`) | Gain vs. WAL |
|---|---:|---:|---:|---|
| **Disjoint Updates** (10k rows) | 1 | **19,898 tx/s** (p99 0.08ms) | 16,696 tx/s (p99 0.12ms) | 0.84x |
| **Disjoint Updates** (10k rows) | 16 | 18,652 tx/s (p99 18.38ms) | **58,957 tx/s** (p99 **4.96ms**) | **3.2x** (**3.7x lower p99**) |
| **Disjoint Updates** (10k rows) | 32 | 16,791 tx/s (p99 33.91ms) | **64,124 tx/s** (p99 **10.03ms**) | **3.8x** (**3.4x lower p99**) |
| **Shared-Page Updates** | 16 | 19,543 tx/s (p99 18.33ms) | **68,982 tx/s** (p99 **4.42ms**) | **3.5x** (**4.1x lower p99**) |
| **Read-Modify-Write Tx** (`SELECT` + `UPDATE`) | 16 | 7,843 tx/s (p99 33.55ms) | **45,937 tx/s** (p99 **6.12ms**) | **5.9x** (**5.5x lower p99**) |
| **Batch Inserts** (20 rows/tx) | 16 | 4,956 tx/s (p99 54.09ms) | **14,641 tx/s** (p99 **9.13ms**) | **3.0x** (293k rows/s) |
| **Mixed 80% Read / 20% Write** | 16 | 42,438 ops/s (p99 8.27ms) | **98,500 ops/s** (p99 **2.98ms**) | **2.3x** (**2.8x lower p99**) |
| **Hot-Row Contention** (4 rows) | 16 | 20,544 tx/s (p99 18.33ms) | **47,279 tx/s** (p99 **4.22ms**) | **2.3x** (**4.3x lower p99**) |

**Automatic `BEGIN CONCURRENT` on HC-Tree:** Both Pure-Go and CGO drivers automatically detect HC-Tree databases and execute write transactions and autocommit writes with `BEGIN CONCURRENT` even when `_txlock=concurrent` is omitted from the DSN — sustaining ~`15,175 tx/s` (`CGO_ENABLED=0`) and ~`14,081 tx/s` (`CGO_ENABLED=1`) on 16-writer `BatchInsert20` (vs. ~`2,155 tx/s` with plain `BEGIN`).

---

### Limitations by Configuration

#### Feature & Compatibility Matrix

| Capability | WAL | Multiwriter (`vfs=multiwriter`) | HC-Tree (`hctree=1`) |
|---|---|---|---|
| **Build / Platform Support** | All platforms (`CGO_ENABLED=0` & `1`) | `CGO_ENABLED=0` on `linux/amd64` & `windows/amd64` only | Linux & macOS (`CGO_ENABLED=0` & `1`; POSIX only) |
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

#### 1. WAL Limitations
- **Single-writer bottleneck & tail latency**: Only one writer can hold the WAL lock at a time. At 16–32 concurrent writers, queuing inflates p99 commit latency to `53–104ms` under `_sync=NORMAL` and `1.0–2.6s` under `_sync=FULL`.
- **Read-to-write transaction upgrades fail immediately without `_txlock=immediate`**: A deferred transaction (`BEGIN`) that reads and later attempts to write fails immediately with `SQLITE_BUSY` (ignoring `busy_timeout`) if another writer committed since its snapshot began, and HA does not auto-retry `SQLITE_BUSY` on non-multiwriter/non-hctree DSNs.
- **Local filesystem required**: WAL shared-memory (`-shm`) requires a local filesystem supporting POSIX/Windows file locking and `mmap` (do not place databases on NFS/SMB).

#### 2. Multiwriter Limitations
- **Pure-Go `linux/amd64` & `windows/amd64` only**: The bundled `sqlite-hctree-multiwriter/ccgo` VFS is compiled only when `CGO_ENABLED=0` on `amd64` Linux and Windows. `CGO_ENABLED=1` builds (including the official Docker image) and `arm64`/`darwin` builds fail with `no such vfs: multiwriter` (and `--extensions` loads extensions *after* `sqlite3_open_v2`, so it cannot bootstrap `vfs=multiwriter` on initial open).
- **Requires `--async-replication` or 2PC for cluster replication**: Using default synchronous commit-hook replication with `vfs=multiwriter` can publish changesets for transactions that subsequently fail page validation with `SQLITE_BUSY_SNAPSHOT`.
- **`mw_rebase=1` only applies to write-only point statements**: Transactions that run `SELECT`/`WITH`/`VALUES`, table scans, joins, subqueries, triggers, virtual tables, DDL, `AUTOINCREMENT`, `REPLACE`, rolled-back savepoints, or modify the same row twice cannot be rebased and fall back to page-level validation and full transaction retry.
- **2-second DDL pause under concurrent writes**: Any DDL statement (`CREATE`, `ALTER`, `DROP`, including HA's one-time lazy `ha_outbox` creation on first replicated write) waits up to `2s` for active write transactions on other connections to finish.
- **Engine & resource constraints**:
  - Requires `journal_mode=WAL`, `locking_mode=NORMAL`, and `auto_vacuum=NONE`; `PRAGMA page_size` on a new database is ignored; local filesystem only.
  - While open, `<db>-mw*` log/segment files contain uncompacted commits — do not copy or inspect the raw database file with external tools unless opened via multiwriter (`mw_mp=1`) or backed up via HA's `/download` endpoint.
  - Speculative visibility (`mw_spec=1`, default on) lets dependent writers read installed commits before their group `fsync` finishes; a commit is never acknowledged before it is durable on disk, though an unacknowledged writer may transiently observe rows lost on power failure (set `mw_spec=0` to disable).
  - Read validation does not cover page 1 header reads or cross-file `ATTACH` atomicity. Long-lived open read transactions hold back GC of old page versions, large transactions require 2–3x their size in RAM, and falling behind on compaction can return `SQLITE_FULL`.

#### 3. HC-Tree Limitations
- **Experimental prototype — no crash or power-loss recovery**: HC-Tree does not maintain a crash-recovery WAL/rollback journal on disk. An OS crash, `SIGKILL`, or power outage can corrupt the local database (`<db>`, `<db>-pagemap`, `<db>-log-*`). Use HC-Tree only when NATS JetStream cluster replication can rebuild or replace a failed node.
- **Backups & snapshots use `VACUUM INTO`**: SQLite's Online Backup API (`sqlite3_backup_*`) and `sqlite3_serialize()` do **not** work on HC-Tree databases. `GET /download`, `GET /databases/{id}`, `POST /snapshot`, and `--snapshot-interval` export HC-Tree databases as standard single-file SQLite databases via `VACUUM INTO`, and `--from-latest-snapshot` automatically converts the downloaded snapshot back into HC-Tree format when `hctree=1` is set on the DSN.
- **Format conversion & `BEGIN CONCURRENT`**: Opening an existing stock SQLite file (or restoring a snapshot / preload file) with `hctree=1` stages a `VACUUM INTO 'file:...?hctree=1'` conversion before replacing the database files on disk; reopening an existing HC-Tree database (where `<db>-pagemap` already exists) preserves HC-Tree mode even without `hctree=1`. Write transactions and autocommit writes automatically execute `BEGIN CONCURRENT` unless overridden by an explicit `_txlock` mode.
- **Requires `--async-replication` or 2PC for cluster replication**: Same commit-hook ordering constraint as multiwriter on `SQLITE_BUSY_SNAPSHOT` validation failures.
- **Single-process & POSIX-only**: All connections to an HC-Tree database must reside in the **same OS process** (no external CLI/worker process sharing, and stock `sqlite3` tools cannot read the `Hctree database` file format). Supported on POSIX systems (Linux/macOS) only — not supported on Windows.
- **SQL & memory constraints**: In-place `VACUUM` is a no-op (`VACUUM INTO` is supported), `PRAGMA locking_mode` is a no-op, and `BEGIN EXCLUSIVE` behaves like plain `BEGIN`. A transaction cannot commit while an unfinalized `SELECT` cursor is open on the same connection. Very large transactions that exceed available RAM (e.g., large `CREATE INDEX` builds) are inefficient, and any DDL statement fails validation if another client writes concurrently.

## Usage

### HA Client

Connect using the built-in HA client:

```bash
ha -r http://localhost:8080
```

Special commands:
- `SHOW DATABASES;`: List all databases
- `CREATE DATABASE dsn;`: Create a new database
- `DROP DATABASE id;`: Drop a database
- `SET DATABASE TO id;`: Switch to a specific database
- `UNSET DATABASE;`: Use default database
- `EXIT;`: Quit client

### Transaction Operations

- `HISTORY n`: Retrieve transactions from sequence point `n`
- `UNDO n`: Revert transactions from sequence `n`
- `UNDOE n`: Roll back entity modifications from sequence `n`
- `UNDOT n`: Revert transactions affecting entities from sequence `n`

Where `n` can be a sequence number or time duration (e.g., `'5m'`).

### PostgreSQL Client

```bash
PGPASSWORD=ha psql -h localhost -U ha -p 5432
```

### MySQL Client

```bash
mysql -h localhost --port 3306 -u ha
```

## Proxy and Replicate Other Databases

HA can proxy connections to PostgreSQL, MySQL databases or any [Debezium source connector](https://debezium.io/documentation/reference/stable/connectors/index.html) database, replicating their data to achieve high availability and enable faster queries.

![HA Proxy Architecture](ha_proxy.png)

### Proxy and Replicate PostgreSQL

[PostgreSQL Example](https://github.com/litesql/ha/tree/main/examples/proxy-postgresql)

### Proxy and Replicate MySQL

[MySQL Example](https://github.com/litesql/ha/tree/main/examples/proxy-mysql)

### Proxy and Replicate Oracle via Debezium

[Oracle Example](https://github.com/litesql/ha/tree/main/examples/proxy-oracle-debezium)

## Two-Phase Commit (2PC) example

### 1. Start the First HA Instance

```bash
mkdir db1
ha -n node1 --nats-port 0 "file:db1/mydatabase.db?_journal=WAL&_timeout=5000&_sync=NORMAL&2pcPeers=http://localhost:8081"
```

### 2. Start a Second HA Instance

```bash
mkdir db2
ha -n node2 --nats-port 0 -p 8081 "file:db2/mydatabase.db?_journal=WAL&_timeout=5000&_sync=NORMAL&2pcPeers=http://localhost:8080"
```

## API Documentation

- **HTTP API**: [https://litesql.github.io/ha/#5](https://litesql.github.io/ha/#5)
- **gRPC API**: [https://buf.build/litesql/sqlite-ha/sdks/main:grpc](https://buf.build/litesql/sqlite-ha/sdks/main:grpc)
- **OpenAPI Spec**: See `openapi.yaml` in the repository or access http://localhost:8080/docs

## Contributing

Contributions are welcome! Please:

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests if applicable
5. Submit a pull request

For major changes, please open an issue first to discuss the proposed changes.

## License

This project is licensed under the Apache License 2.0 - see the [LICENSE](LICENSE) file for details.
