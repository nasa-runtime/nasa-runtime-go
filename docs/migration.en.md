# Integration and upgrades

[中文](migration.md) | [English](migration.en.md)

## Dependency source

The current go.mod declares `module nasa`. Source consumers use `replace nasa => <actual checkout>` and import `nasa/<component>`. The root nasa package documents the module; it does not re-export component APIs like the Rust facade.

A versioned GitHub module requires an actual resolvable module path plus matching internal imports and consumer instructions. No fictional go get version is provided. The toolchain minimum is defined by go.mod.

## Resource ownership

Choose one owner per client, task domain and listener. Prepare resources, declare direct dependencies, share admission, drain actual work and then close resources. Global Init, package-level schedules and the older Executor do not inherit the instance-owner contract. Startup contexts are not permanent background contexts. Old Handles never rebind to a new owner with the same name.

## Capability and data mapping

In Go, select RedisJob, Kafka, discovery, Mapper and other capabilities through constructors and explicit wiring. Map the sources and resources assembled by Rust features, YAML and macros to the corresponding Go entry points. Saga uses an external coordinator. [Component index](../README.en.md)

SQL Source binds a database explicitly and rejects cross-source nesting. Generic COMMIT errors remain Unknown. AfterCommit is an in-memory notification, not durable delivery.

Before mixing clients, fix Redis keys/fields, consumer groups, partition count, hash, profile, JSON null rules and integer ranges. ProfileJavaV1 and ProfileRustV2 have different ACK protection. Snowflake worker IDs are permanently consumed; stopping old generators and proving a disjoint historical ID space is necessary. Deleting keys or changing incarnation is not that proof.

Positive grouped-cache TTL requires Redis hash field expiration. Failure does not silently create a permanent field. Empty Go bytes are not JSON null. Detailed [Snowflake](../nadis/SNOWFLAKE.md) and [cache](../cacheable/GROUPED_CACHE.md) contracts are Chinese.

## RedisJob layout and ownership

Bind each `Qualifier` to an explicit client through `NewSources`. Before switching nodes, check the namespace, shard and bucket counts, dispatch group, Pub/Sub mode, runtime marker, Worker contract revision, schema and codec. Retain the stable instance identity across restarts and use a unique `StartupID` for each process start.

Shared wire names and key layout cover part of the interoperability contract. Coordinate Go's `CLEANING`, `CLEANED` and explicit reentry with a single owner. Drain the previous owner and retain its unresolved intents before transferring control. Read the current durable records before deciding which actions can resume. [RedisJob component guide](../nadis/job/README.en.md)

## Switching and rollback

Validate new resources and protocol compatibility, switch admission, then drain old owners. Reverting a binary cannot undo committed transactions, consumed worker IDs, accepted Saga starts or irreversible layout changes. Preserve original identity and unknown-result recovery. Git and actual published versions carry compatibility history; these documents describe the current implementation.
