---
layout: page
title: About
permalink: /about/
---

**HA** is a free and open-source highly available SQLite cluster powered by an embedded or external NATS JetStream server.

## Key Capabilities

- **Multiple Protocols & Drivers**: Connect over HTTP, [Connect/gRPC](https://buf.build/litesql/sqlite-ha/sdks/main:grpc), MySQL and PostgreSQL wire protocols, the [go-ha `database/sql` driver](https://github.com/litesql/go-ha), the [JDBC HA driver](https://github.com/litesql/jdbc-ha), or the built-in Model Context Protocol (`/mcp`) endpoint.
- **Flexible Cluster Modes**: Run leaderless clusters (with built-in LWW / column-LWW strategies or custom Go interceptors), leader-based write routing, or synchronous two-phase commit (2PC).
- **High-Concurrency Storage Engines**: Choose per database between stock SQLite **WAL**, **Multiwriter** (`vfs=multiwriter` with group commit and row-level rebase), and **HC-Tree** (`hctree=1` optimistic row/key-range MVCC).
- **Local Replicas**: Embed live local read/write replicas in Go applications with [go-ha](https://github.com/litesql/go-ha), or read-only replicas with the [ha-sync SQLite extension](https://github.com/litesql/ha-sync).
- **CDC & Edge Proxy**: Stream Change Data Capture (CDC) events, proxy and replicate PostgreSQL or MySQL databases to the edge, or consume Debezium events from Kafka.
- **Operations & Observability**: Take automated JetStream snapshots, query across local database shards (`/*+ db=... */`), inspect transaction history and undo committed changes, and export OpenTelemetry metrics, logs, and traces.

## Links

- [GitHub Repository](https://github.com/litesql/ha)
- [Documentation](/ha/)
- [License (Apache 2.0)](/ha/license/)
