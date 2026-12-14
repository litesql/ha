---
layout: page
title: Downloads
permalink: /downloads/
---

## Download the latest HA Release

| Operating System | Architecture | Package |
|------------------|--------------|---------|
| Linux            | amd64 (x86_64) | [ha_Linux_x86_64.tar.gz](https://github.com/litesql/ha/releases/latest/download/ha_Linux_x86_64.tar.gz) |
| Linux            | arm64        | [ha_Linux_arm64.tar.gz](https://github.com/litesql/ha/releases/latest/download/ha_Linux_arm64.tar.gz) |
| macOS            | amd64 (x86_64) | [ha_Darwin_x86_64.tar.gz](https://github.com/litesql/ha/releases/latest/download/ha_Darwin_x86_64.tar.gz) |
| macOS            | arm64        | [ha_Darwin_arm64.tar.gz](https://github.com/litesql/ha/releases/latest/download/ha_Darwin_arm64.tar.gz) |
| Windows          | amd64 (x86_64) | [ha_Windows_x86_64.zip](https://github.com/litesql/ha/releases/latest/download/ha_Windows_x86_64.zip) |
| Windows          | arm64        | [ha_Windows_arm64.zip](https://github.com/litesql/ha/releases/latest/download/ha_Windows_arm64.zip) |

All releases and checksums are available on [GitHub Releases](https://github.com/litesql/ha/releases/latest).

> **Note (Release Binaries vs. Docker Image)**:
> - **Pre-built release binaries** are compiled with `CGO_ENABLED=0` (using the pure-Go SQLite driver). They are self-contained and portable, use `_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)` DSN options by default, include the built-in `multiwriter` VFS on `linux`, `darwin`, and `windows` (`amd64`/`arm64`), support `hctree=1` on POSIX platforms, and do **not** support loading dynamic SQLite C extensions (`--extensions`).
> - **Official Docker images** (`ghcr.io/litesql/ha`) and source builds with `CGO_ENABLED=1` use the CGO SQLite driver (`go-sqlite3-hctree`), use `_timeout=5000&_journal=WAL&_sync=NORMAL` DSN options by default, include the built-in `multiwriter` VFS (`sqlite-hctree-multiwriter/cgo`), and support `hctree=1` as well as dynamic SQLite extensions via `--extensions`.

## Install from source

Requires Go 1.27+:

```sh
go install github.com/litesql/ha@latest
```

## Run with Docker

With persistent storage mounted at `/data` (stores NATS JetStream state and database files):

```sh
docker run --name node1 \
  -e HA_CREATE_DB_DIR=/data -v ha-data:/data \
  -p 5432:5432 -p 8080:8080 -p 4222:4222 \
  ghcr.io/litesql/ha:latest
```

Or run an ephemeral in-memory node:

```sh
docker run --name ha \
  -e HA_MEMORY=true \
  -p 5432:5432 -p 8080:8080 -p 4222:4222 \
  ghcr.io/litesql/ha:latest
```

## Deploy on Kubernetes with Helm

1. Add the [litesql Helm charts repository](https://litesql.github.io/helm-charts):

```sh
helm repo add litesql https://litesql.github.io/helm-charts
```

2. Update the chart repository:

```sh
helm repo update
```

3. Install HA:

```sh
helm install ha litesql/ha
```

Visit the [litesql Helm charts repository](https://litesql.github.io/helm-charts) for chart configuration options.
