# nadis

[中文](README.md) | [English](README.en.md)

`nasa/nadis` provides Redis batching, microbatching, distributed locks, election, Pub/Sub, Stream events and Snowflake IDs. The host creates its `go-redis/v9` client, configures authentication, TLS, pooling and timeouts, and keeps it available until all borrowers exit. Each entry point defines when retries are safe and which outcomes require reconciliation.

| Capability | Entry point and contract |
| --- | --- |
| Pipeline and microbatching | `NewPipeline` collects commands for `Session.Execute`. `NewAutoPipeline` batches submissions over the network. Use the ticket or submission result to observe each operation's outcome. |
| Lock and election | `NewLocker` and `Elect` manage Redis ownership. Downstream writes need fencing recognized by the downstream system. |
| Pub/Sub and Stream events | Pub/Sub provides transient notifications. Stream publication keeps durable entries under the configured Redis retention policy and follows the event envelope described in the [reference](README.md#普通-redis-stream-事件). |
| Snowflake IDs | Managed allocation preserves a non-reusing worker-ID ledger and bounds logical time advance. [ID contract](SNOWFLAKE.md) |
| Partition consumption | `nasa/nadis/partition` tracks owner authority, execution, pending entries and acknowledgement responsibility. [Partition reference](docs/partition.md) |
| Search | `nasa/nadis/search` binds typed Redis Search access. JSON document access also requires the corresponding Redis functionality. [Search reference](search/README.md) |
| RedisJob | `nasa/nadis/job` runs durable ordinary and Fanout jobs with typed definitions, delivery, leases, recovery and reconciliation. [RedisJob guide](job/README.en.md) |

## RedisJob durable tasks

Ordinary jobs use Worker Streams. Fanout creates shard records and targeted inbox entries for a compatible executor snapshot. A target persists acceptance before claiming a lease under the current assignment. The runtime scans receipts, Ready records and due indexes to resume work when notifications are lost.

The host declares a source, layout, runtime configuration and handler bindings. `NewRuntimeNode` accepts a subscription already acknowledged by Redis, and `NewRuntimeNodeWithSubscriptionPlan` gives the node responsibility for opening and recovering its subscription. Ordinary and Fanout roles can share a registry, heartbeat and execution capacity. An expired hint ends that attempt and preserves any confirmed acceptance. A durable write with an unknown outcome closes admission and retains its original identity for reconciliation. [Attachment, deadlines and recovery](job/README.en.md#prepare-and-run-a-node)

Use `Snapshot`, `Run` and `Wait` to observe readiness, accepted work, actual exit and unresolved operations. Host shutdown closes admission before draining accepted work and releasing dependencies. The host manages task definitions and new Fanout requests. For mixed-language deployment, verify operation-level compatibility and use one coordination owner for Go's extended Fanout cleanup and reentry. [Integration and upgrades](../docs/migration.en.md#redisjob-layout-and-ownership)
