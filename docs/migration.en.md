# Integration and upgrades

[中文](migration.md) | [English](migration.en.md)

## Dependency source

The current go.mod declares `module nasa`. Source consumers use `replace nasa => <actual checkout>` and import `nasa/<component>`. The root nasa package documents the module; it does not re-export component APIs like the Rust facade.

A versioned GitHub module requires an actual resolvable module path plus matching internal imports and consumer instructions. No fictional go get version is provided. The toolchain minimum is defined by go.mod.

## Resource ownership

Choose one owner per client, task domain and listener. Prepare resources, declare direct dependencies, share admission, drain actual work and then close resources. Global Init, package-level schedules and the older Executor do not inherit the instance-owner contract. Startup contexts are not permanent background contexts. Old Handles never rebind to a new owner with the same name.

## Capability and data mapping

Go does not provide Rust feature switches, unified YAML, Mapper macros, RedisJob, Kafka, discovery catalogs or a Go Saga orchestrator. Select implemented entries from the [component index](../README.en.md); copying Rust configuration does not install adapters.

SQL Source binds a database explicitly and rejects cross-source nesting. Generic COMMIT errors remain Unknown. AfterCommit is an in-memory notification, not durable delivery.

Before mixing clients, fix Redis keys/fields, consumer groups, partition count, hash, profile, JSON null rules and integer ranges. ProfileJavaV1 and ProfileRustV2 have different ACK protection. Snowflake worker IDs are permanently consumed; stopping old generators and proving a disjoint historical ID space is necessary. Deleting keys or changing incarnation is not that proof.

Positive grouped-cache TTL requires Redis hash field expiration. Failure does not silently create a permanent field. Empty Go bytes are not JSON null. Detailed [Snowflake](../nadis/SNOWFLAKE.md) and [cache](../cacheable/GROUPED_CACHE.md) contracts are Chinese.

## Switching and rollback

Validate new resources and protocol compatibility, switch admission, then drain old owners. Reverting a binary cannot undo committed transactions, consumed worker IDs, accepted Saga starts or irreversible layout changes. Preserve original identity and unknown-result recovery. Git and actual published versions carry compatibility history; these documents describe the current implementation.
