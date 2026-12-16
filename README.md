# go-ha

[![Go Reference](https://pkg.go.dev/badge/github.com/litesql/go-ha.svg)](https://pkg.go.dev/github.com/litesql/go-ha)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

A Go `database/sql` base driver providing high availability for SQLite databases through NATS-based (or kafka using [https://github.com/litesql/go-kafka-ha](https://github.com/litesql/go-kafka-ha)) replication.

## Features

- **High Availability**: Ensure your SQLite databases remain accessible and consistent across multiple nodes.
- **Replication**: Synchronize data across nodes using NATS messaging.
- **Flexible Conflict Resolution**: Customize replication strategies and handle conflicts with `ChangeSetInterceptor`.
- **Cluster Modes**:
  - **Leaderless**: Read/write from any node with last-writer-wins resolution.
  - **Leader-based**: Redirect writes to a leader to prevent conflicts.
  - **Two-phase Commit**: Read and write from any node using a 2PC strategy over gRPC streams to guarantee consistency across the cluster.
- **NATS Integration**: Choose between embedded or external NATS servers.
- **Seamless Integration**: Drop-in replacement for existing Go `database/sql` usage.
- **gRPC Support**: Expose database operations via gRPC for remote access the sqlite database.
- **Snapshotting**: Automatic database snapshots for efficient synchronization.
- **Cross-database Queries**: Transparently execute cross-shard queries using SQL hints `/*+ db=DSN */`.
- **Transaction Undo**: Revert already committed transactions.

## Architecture

go-ha enables high availability for SQLite by replicating changes across multiple nodes using NATS as the messaging backbone. Each node maintains a local SQLite database and publishes changes to a NATS stream. Other nodes subscribe to this stream and apply the changes, ensuring data consistency.

The NATS publisher assigns a content-derived message ID to each changeset so JetStream can deduplicate identical publications within the stream's duplicate window. This does not deduplicate semantically equivalent changesets with different serialized content.

## Comparison with SQLite Session Extension

go-ha provides a modern alternative to [SQLite's session extension](https://sqlite.org/sessionintro.html) with enhanced capabilities:

| Feature | go-ha | Session Extension |
|---------|-------|-------------------|
| DDL Replication | ✓ | ✗ |
| DML Replication | ✓ | ✓ |
| Multi-node Cluster | ✓ | ✗ |
| NATS Integration | ✓ | ✗ |
| Conflict Resolution | ✓ (Customizable) | Limited |
| gRPC Support | ✓ | ✗ |
| Cross-database Queries | ✓ | ✗ |

go-ha is designed for distributed systems requiring schema synchronization across nodes, while the session extension is suited for simpler peer-to-peer synchronization.

## Installation

```bash
go get github.com/litesql/go-ha
```

## Quick Start

### Basic Usage

### Instance 1

```go
package main

import (
    "database/sql"
    "github.com/litesql/go-ha"
	sqlite3ha "github.com/litesql/go-sqlite3-ha"
)

func main() {
    slog.SetLogLoggerLevel(slog.LevelDebug)
    // Open a connection with HA enabled
    c, err := sqlite3ha.NewConnector("file:my.db?_journal=WAL&_timeout=5000",
		ha.WithName("instance1"),
        ha.WithReplicationID("example"),
		ha.WithGrpcPort(5000),		
		ha.WithEmbeddedNatsConfig(&ha.EmbeddedNatsConfig{
			Port: 4222,
		}))
	if err != nil {
		panic(err)
	}
	defer c.Close()

	db := sql.OpenDB(c)
	defer db.Close()

    // Use like any other database/sql driver
    _, err = db.Exec("CREATE TABLE IF NOT EXISTS users (id INTEGER PRIMARY KEY, name TEXT)")
    if err != nil {
        panic(err)
    }

    // Insert data
    _, err = db.Exec("INSERT INTO users (name) VALUES (?)", "Alice")
    if err != nil {
        panic(err)
    }
}
```

### Instance 2 (leader-based)

```go
package main

import (
    "database/sql"
    "github.com/litesql/go-ha"
	sqlite3ha "github.com/litesql/go-sqlite3-ha"
)

func main() {
    slog.SetLogLoggerLevel(slog.LevelDebug)
    db, err := sql.Open("sqlite3-ha", "file:my2.db?_journal=WAL&_timeout=5000&replicationURL=nats://localhost:4222&replicationID=example&name=instance2&grpcInsecure=true&leaderProvider=static:localhost:5000")
	if err != nil {
		panic(err)
	}
	defer db.Close()

	_, err = db.Exec("INSERT INTO users(name) values('grpc leader redirect')")
	if err != nil {
		panic(err)
	}

	var name string
	err = db.QueryRowContext(context.Background(), "SELECT name FROM users ORDER BY rowid desc LIMIT 1").Scan(&name)
	if err != nil {
		panic(err)
	}

	fmt.Println("User:", name)
}
```

### Cross-Database Queries

Execute queries across multiple databases using SQL hints:

```go
// Query data from all loaded databases from the driver
rows, err := db.Query("/*+ db=.* */ SELECT * FROM users WHERE id = ?", 1)
if err != nil {
    panic(err)
}
defer rows.Close()
```

### Conflict Resolution (`ChangeSetInterceptor`)

In leaderless / multi-master clusters, configure one of the built-in `ChangeSetInterceptor` implementations via `ha.WithChangeSetInterceptor(...)` (or the `conflictResolution` DSN parameter):

```go
// 1. Schema-less Last-Writer-Wins (tracks per-row timestamps & tombstones in ha_lww_versions)
lww := ha.NewLastWriterWinsInterceptor()

// 2. Column-based Last-Writer-Wins / Monotonic Version (compares a column on the table itself)
colLWW := ha.NewColumnLWWInterceptor("updated_at",
    ha.WithTableVersionColumn("documents", "version"),
)

// 3. Filtering & Composition (e.g., ignore local-only tables, then resolve conflicts with LWW)
interceptor := ha.NewCompositeInterceptor(
    ha.NewIgnoreTablesInterceptor("local_sessions", "cache"),
    lww,
)

c, err := sqlite3ha.NewConnector("file:my.db?_journal=WAL",
    ha.WithName("node-1"),
    ha.WithChangeSetInterceptor(interceptor),
)
```

Built-in interceptors include:
- `NewLastWriterWinsInterceptor(opts...)`: Schema-less LWW using `Change.TsNs` / `ChangeSet.Timestamp` with deterministic node-name tie-breaking, local commit tracking, and delete tombstones.
- `NewColumnLWWInterceptor(column, opts...)`: Column-based LWW / version comparison supporting integers, floats, `time.Time`, RFC3339 / SQLite timestamps, and lexicographical HLC strings.
- `NewFilterInterceptor(fn)`, `NewAllowTablesInterceptor(tables...)`, `NewIgnoreTablesInterceptor(tables...)`, `NewAllowOperationsInterceptor(ops...)`, `NewIgnoreOperationsInterceptor(ops...)`: Declarative filtering by table, operation, or custom predicate.
- `NewCompositeInterceptor(interceptors...)`: Chains multiple interceptors (`BeforeApply` in order, `AfterApply` in reverse order).
- `ChangeSetInterceptorFuncs` and `NewNoopInterceptor()`: Lightweight function adapter and embeddable no-op base.

## Drivers

go-ha provides several driver implementations:

- **[go-sqlite3-ha](https://github.com/litesql/go-sqlite3-ha)**: CGO-based driver using `go-sqlite3`.
- **[go-sqlite-ha](https://github.com/litesql/go-sqlite-ha)**: CGO-free driver using `modernc.org/sqlite`.
- **[go-remote-ha](https://github.com/litesql/go-remote-ha)**: Remote-only driver for accessing HA clusters via gRPC.
- **[go-sqlite3-wasm-ha](https://github.com/litesql/go-sqlite3-wasm-ha)**: CGO-free driver using `github.com/ncruces/go-sqlite3`.

## Configuration Options

| DSN Parameter          | Description                                                                 | Default         |
|------------------------|-----------------------------------------------------------------------------|-----------------|
| asyncPublisher         | Enables asynchronous publishing of replication events using outbox pattern. | false           |
| autoStart              | Automatically starts publisher, subscriber and snapshotter on initialization.| true            |
| conflictResolution     | Built-in conflict resolution interceptor: `lww`, `lww:<column>`, `column:<column>`, or `noop`. | |
| forcePublishBeforeStart | Force publish data to stream before complete the start proccess            | false |
| replicationID          | Unique ID for this replication instance.                                    | [database filename] |
| deliverPolicy          | Delivery policy for replication events (`all`, `last`, etc.).              | all             |
| disableSubscriber      | Disables the replication subscriber.                                        | false           |
| disablePublisher       | Disables the replication publisher.                                         | false           |
| disableDBSnapshotter   | Disables database snapshotter for initial sync.                             | false           |
| disableDDLSync         | Disables synchronization of DDL changes.                                    | false           |
| grpcInsecure           | Use insecure gRPC connections.                                              | false           |
| grpcPort               | TCP port for gRPC server.                                                   |                 |
| grpcTimeout            | Timeout for gRPC operations.                                                | 5s              |
| grpcToken              | Authentication token for gRPC server.                                       |                 |
| leaderProvider         | Leader election strategy (e.g., `dynamic:local-host:port`, `static:remote-host:port`).                |                 |
| name                   | Node name in the cluster.                                                   |                 |
| natsConfigFile         | Path to NATS server config file.                                            |                 |
| natsMaxPayload         | Maximum allowed payload size for embedded NATS messages (bytes).           |                 |
| natsName               | Name for embedded NATS server.                                              |                 |
| natsPort               | Port for embedded NATS server.                                              | 4222            |
| natsUser               | Username for embedded NATS server.                                              |             |
| natsPass               | Password for embedded NATS server.                                              |             |
| natsStoreDir           | Data directory for embedded NATS server.                                    |                 |
| natsWebSocketPort      | WebSocket Port for embedded NATS server. |                |
| natsWebSocketNoTLS     | Disable WebSocket TLS for embedded NATS | false  |
| natsEnableLogs         | Enable embedded Nats logs | false |
| otel                   | Enable OpenTelemetry with global providers | false |
| publisherTimeout       | Timeout for publishing replication events.                                  | 15s             |
| replicationStream      | Name of the NATS stream for replication.                                    |                 |
| replicationURL         | NATS server URL for replication.                                            |                 |
| replicas               | Number of replicas for high availability (replication stream, snapshots and the leader election bucket). | 1               |
| rowIdentify            | Row identification strategy: `pk`, `rowid`, or `full`.                      | pk              |
| snapshotInterval       | Interval between database snapshots.                                        | 1m              |
| streamMaxAge           | Maximum age of messages in replication stream.                              |                 |
| metadataRetention      | Retention duration for internal metadata compaction (`ha_lww_versions` and `COMMITTED` `ha_2pc_transactions`). | `streamMaxAge` |
| 2pcPeers      | Comma-separated list of peer addresses participating in distributed two-phase commit coordination. | |
| 2pcTimeout    | Timeout for distributed two-phase commit coordination. | 60s |
| outboxBatchSize | Maximum number of outbox records processed in a single batch. | 100 |

## Performance Considerations

- Use embedded NATS for single-machine deployments to reduce latency.
- Configure `snapshotInterval` based on your write frequency.
- For high-throughput scenarios, consider leader-based clusters to avoid conflicts.
- Monitor NATS stream size and adjust `streamMaxAge` to prevent unbounded growth.

## Observability

Mount the connector's handlers on an HTTP server managed by your application:

```go
mux := http.NewServeMux()
mux.Handle("/", connector.ObservabilityHandler())
log.Fatal(http.ListenAndServe(":8080", mux))
```

The handler exposes:

- `GET /healthz`: liveness and current cluster status.
- `GET /readyz`: readiness; returns `503` until startup completes, the database responds to `Ping`, the configured NATS connection is connected, and a dynamic leader is known.

Replication lag is reported in messages. For JetStream consumers it includes both pending and delivered-but-unacknowledged messages; other subscriber implementations report the local published/applied sequence difference. The health responses include the current leader target, NATS status, sequence numbers, lag by consumer node, and the last snapshot time when the snapshotter exposes it. Snapshotters can expose that timestamp by implementing `LatestSnapshotTime() time.Time`.

## OpenTelemetry

OpenTelemetry instrumentation is optional. Configure the SDK and exporters in your application, then pass the providers to the connector:

```go
connector, err := ha.NewConnector(
    dsn, driver, hooksFactory, backupFn,
    ha.WithOpenTelemetry(meterProvider, tracerProvider),
)
```

The connector records replication publish/apply and snapshot counts, failures, and durations, and HTTP request counts and durations for requests handled by `ObservabilityHandler`. It emits spans for publish, apply, snapshot, and observability HTTP operations; spans include operation identifiers and errors, and HTTP spans include route, method, and response status. When a global text-map propagator is configured, trace context is carried in replication changesets and extracted by subscribers so each apply span is linked to its publish span. OpenTelemetry metrics also report leadership, readiness, NATS connectivity, published/applied sequence, per-node replication lag, the last snapshot timestamp, and collection errors. Export metrics through the configured OpenTelemetry meter provider and exporter. Passing a nil provider uses the corresponding global OpenTelemetry provider. The application owns provider/exporter shutdown; the connector unregisters its metric callback when closed. The HTTP handler exposes only health and readiness endpoints.


## Troubleshooting

### Common Issues

- **Replication not working**: Ensure NATS server is running and accessible via `replicationURL`.
- **Conflicts in leaderless mode**: Implement a custom `ChangeSetInterceptor` for complex conflict resolution.
- **Slow synchronization**: Check snapshotter configuration and network latency.
- **gRPC connection errors**: Verify `grpcPort` and `grpcToken` settings.

## Projects Using go-ha

- **[HA](https://github.com/litesql/ha)**: Highly available leaderless SQLite cluster with HTTP and PostgreSQL Wire Protocol
- **[PocketBase HA](https://github.com/litesql/pocketbase-ha)**: Highly available leaderless PocketBase cluster
- **[PocketBase HC](https://github.com/litesql/pocketbase-hc)**: Strictly consistent PocketBase cluster
- **[sqlc-http](https://github.com/walterwanderley/sqlc-http)**: Generate net/http Go server from SQL

## Contributing

We welcome contributions! Please:

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests if applicable
5. Submit a pull request

For major changes, please open an issue first to discuss the proposed changes.

## License

This project is licensed under the MIT License. See the [LICENSE](LICENSE) file for details.