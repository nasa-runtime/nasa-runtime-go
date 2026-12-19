# nasa-runtime-go

[中文](README.md) | [English](README.en.md)

**Explicit lifecycle, bounded execution and infrastructure components for Go server applications.**

The project separates resource preparation, business admission, actual execution and shutdown responsibility. Startup failures occur before admission; waiter timeouts do not release capacity still in use. SQL commit uncertainty, Redis acknowledgements and Saga start outcomes preserve their own evidence boundaries.

**Java, Rust and Go can share RedisJob runs and nonce receipts.** See [cross-language calls and configuration](nadis/redis-interop.en.md) for manual triggers, retries and Fanout boundaries.

Go uses explicit component wiring. It provides typed MySQL and PostgreSQL Mapper queries, write commands, parameterized caching and observation APIs. SQLite supports trusted SQL construction, typed read-only rows and scalar collections, first-row queries, buffered or cursor reads, transactional writes, typed RETURNING, and metrics bound to the original source. Saga uses a separate coordinator service.

Kafka supports ordinary and fixed-partition consumer groups. Fixed-partition groups can start from a stable group commit or an explicit position and recover from confirmed offsets after reconnecting. See [Kafka](nafka/README.md).

RedisJob lets multiple executors share durable job state. Ordinary jobs use Worker Streams. Fanout routes shards to a snapshot of compatible executors. The runtime admits work after registration, the first heartbeat and any required subscription acknowledgments. Durable indexes recover missed hints and the runtime preserves responsibility for writes whose outcomes are unknown. [RedisJob architecture](#redisjob-durable-task-runtime)

An already prepared SQLite owner can be explicitly transferred to an [napp source component](napp/README.md#sqlite来源生命周期), with same-source migration before dependent components and typed Mapper binding in the original Prepare scope. Shutdown waits for resources, callbacks, logs and the actual file lifetime.
NewSQLiteSourceFactoryComponent and its Batch resource counterpart can instead freeze explicit file options and open synchronously in Prepare, with application cleanup responsibility even when initialization fails before returning an owner.
BindSQLiteConnectionPoolMetrics binds the original pool's four gauges to a readonly Reader in Prepare, ready for explicit integration with managed metric endpoints.
SQLiteSourcePlan freezes resolved source declarations and creates Component or BatchResource descriptions after validating all trusted migration bindings; files still open individually in Prepare.
Hosts that need to observe full cleanup after failed or abnormal initialization can retain a [DataSourcePreparation](natx-sqlite/README.md#可观察的来源准备) before synchronously opening the source.

| Start here | English | 中文 |
| --- | --- | --- |
| Run a task service | [Quickstart](docs/quickstart.en.md) | [快速开始](docs/quickstart.md) |
| Understand boundaries | [Architecture](docs/architecture.en.md) | [架构](docs/architecture.md) |
| Integrate an application | [Integration](docs/migration.en.md) | [接入](docs/migration.md) |
| Contribute | [Contributing](CONTRIBUTING.en.md) | [贡献](CONTRIBUTING.md) |

This is an independent open-source project, unaffiliated with, unsponsored by and not endorsed by the United States National Aeronautics and Space Administration. See [NOTICE](NOTICE).

## RedisJob and counters across Java, Rust and Go

Use the same Redis source `primary`, namespace `billing`, manual job `wallet-sweep` and JSON schema `wallet-sweep`. Retry request `settle-42` with its original payload to recover the same Run ID while the record exists.

| Client | Submit the request | Decrement a Hash field by zero |
| --- | --- | --- |
| Java | `scheduler.triggerJson("wallet-sweep", "settle-42", params)` | `proxy.hDecrByIdempotent(key, field, 0L, nonce)` |
| Rust | `control.trigger(&definition, "settle-42", &payload).await?` | `client.h_decr_by_idempotent(key, field, 0, nonce).await?` |
| Go | `profile.ManualFire(ctx, definition, "settle-42", payload)` | `counter.HDecrBy(ctx, key, field, nonce, 0)` |

For shared counters, use the Java-compatible profile and the same layout marker (`redisProxy` for `primary`). A retry returns the original value. Keep Fanout cancellation and cleanup under one compatible coordinator implementation per source and namespace. See [setup, handlers, permissions and failure outcomes](nadis/redis-interop.en.md).

## Core architecture

```text
Explicit plan → Prepare resources → Start control loops → Open shared Gate
Admission → Capacity permit → Queue/execute → Real outcome → Release permit
Stop → Close admission → Stop triggers → Drain actual work → Close dependencies
```

napp owns the dependency graph and resources, nabudget bounds deadlines/capacity, napart.Runner preserves local partition order, and nasched provides triggers. Standalone use leaves lifecycle integration to the host.

Transactions cover one database domain. AfterCommit is in memory, caches are disposable copies, and the Saga client talks to an external coordinator. The MySQL and PostgreSQL idempotency adapters support durable records within their respective business transaction; the in-memory store is process-local. Other crash recovery, Inbox/Outbox and data-plane fencing require their own persistent protocols.

## RedisJob durable task runtime

`nasa/nadis/job` persists definitions, delivery, execution authority and completion in one Redis source. Ordinary jobs advance through schedule shards and Worker Streams. Fanout creation freezes a snapshot of compatible executors and establishes shard records and targeted inbox entries in batches. A target records durable acceptance before requesting local capacity. Assignment, owner, attempt token and lease authorize execution. [Component guide](nadis/job/README.en.md#runtime-architecture)

| Stage | Application integration |
| --- | --- |
| Prepare | Supply the Redis client, source, layout, runtime configuration, definitions and handlers. Confirm the durable layout, runtime parameters and backend capabilities with `Layout.Confirm`, `RuntimeProfile.Confirm` and `ProbeCapabilities`. |
| Run | Use `NewRuntimeNode` with an acknowledged borrowed subscription or `NewRuntimeNodeWithSubscriptionPlan` to give the node ownership of the Fanout subscription. Both roles share registration, a heartbeat and total execution capacity. |
| Recover | The node scans durable receipt, Ready, root-watch and lease indexes. An expired hint ends that processing attempt and preserves any acceptance already recorded. Source failures reach supervision. An uncertain write closes admission and preserves the original intent. |
| Drain | Call `StopAdmission` to close admission, then allow accepted work to drain under its valid leases. The host closes the borrowed client after the node completes deregistration and all dependent calls exit. Use `Snapshot`, `Run` and `Wait` to observe readiness, in-flight work and unresolved responsibility. |

The host starts new Fanout batches, manages definitions and reconciles unresolved intents. Handler effects in external systems require business idempotency and fencing enforced by those systems. Keep one coordination owner for Go's extended Fanout cancellation cleanup and reentry protocol, and check operation-level compatibility before sharing a source across languages. [Deadline and failure outcomes](nadis/job/README.en.md#hint-deadlines-and-write-outcomes)

## Dependency and imports

Use Go 1.26.4 or newer. The current module path is `nasa`; source consumers use `replace nasa => ../nasa-runtime-go`. No downloadable versioned GitHub module is assumed. The root package documents the module without re-exporting subpackage APIs. Package identifiers for nasaga-runtime and naws-proto are `nasaga_runtime` and `naws_proto`.

## Components

English guides are available for nadis and RedisJob. Most other component references below are in Chinese.

| Component | Import | Current capability |
| --- | --- | --- |
| [napp](napp/README.md) | `nasa/napp` | Dependency plans, admission, shared absolute shutdown deadlines, one-shot business shutdown tasks and fair child budgets, single Service runs, lifecycle phase diagnostics and independent cleanup observation, first stop causes and stop requests without I/O, bounded process signals with explicit graceful and forced exit policies, dynamic dependency readiness and expiry checks, static Service task supervision, finite Batch workloads, Service hook registration, managed business resources, managed tasks and dynamic shutdown tasks, conditional initializer factories, three-phase barriers, initializer cleanup registration and reverse cleanup, typed initializer resources, Hosted task staging and readiness registration, resource handles, named SQL transaction, dedicated session and ordinary pool resource lifecycle adapters, fixed-domain metric reader and HTTP route borrows with retirement binding, managed metric endpoint assembly, immutable deployment identity configuration projection, same-snapshot notification and complete observability identity reuse, frozen application startup notification defaults with same-snapshot rule assembly, same-generation Bearer material adaptation and frozen scrape configuration plans, frozen sources, secret declarations, independent bootstrap authority and provider set retirement, material generations from configuration, frozen environments, confined files and providers, scoped request views with bounded atomic generation changes, file and material content reload with serial periodic refresh, candidate preparation, atomic views and draining; frozen notification provider references and dispatcher budget plans, controlled named notifier registration, sealed directories and single notification delivery with a total deadline and safe retries, an explicitly owned bounded notification dispatcher with real shutdown draining, a same-queue startup runtime, Service notifier registration with delivery after the shared ready barrier, unified slow SQL, execution error and pool-acquisition notification rules with one original provider plan and Mapper route binding in the original Prepare scope with MySQL and PostgreSQL client assembly from the original SQLSource, frozen pool-acquisition alert configuration with active provider references, and original-pool alert binding to the same Service during SQL source preparation |
| [naml](naml/README.md) | `nasa/naml` | Confined file reads and evidence revalidation, frozen profiles, local imports, managed source polling, strict JSON/YAML/TOML, bounded merging, environment overlays, typed binding and explicit redacted projections |
| [nasecret](nasecret/README.md) | `nasa/nasecret` | Bounded decoding from Readers, confined files and providers, Vault/OpenBao KV v2, actual closure and buffer clearing, generation snapshots, scoped reads and retirement, change comparison, explicit consumer batch rotation and destruction |
| [nasecret-http](nasecret-http/README.md) | `nasa/nasecret-http` | Generation-bound trust and mTLS identity, dedicated HTTPS clients, two-phase rotation and request draining |
| [nabudget](nabudget/README.md) | `nasa/nabudget` | Request deadlines and execution capacity |
| [napart](napart/README.md) | `nasa/napart` | Fixed local partitions, bounded admission and outcomes |
| [nasched](nasched/README.md) | `nasa/nasched` | One-shot, periodic, cron and time-wheel scheduling |
| [natx](natx/README.md) | `nasa/natx` | Local SQL transactions, named sources, transaction qualification before connection acquisition, explicit seven-category connection rejection counters, actual transaction-scope refusal recording and an independent metric reader, managed exclusive scopes on existing transaction connections with actual slot acquisition observation, after-commit notifications, PostgreSQL commit evidence, bounded dedicated sessions, scoped prepared queries with healthy pool reuse, structured transactions on the original connection, draining of underlying pgx cleanup, and source-bound nonblocking alerts at actual pool acquisition timeout endpoints |
| [namigrate-core](namigrate-core/README.md) | `nasa/namigrate-core` | Bounded migration metadata, immutable history comparisons, dirty/checksum gates and frozen mode/lock budgets; no database execution |
| [namapper-core](namapper-core/README.md) | `nasa/namapper-core` | Checked pagination, borrowed batches, structured PostgreSQL/MySQL/SQLite binds, dialect-specific trim/where/set, ordering allowlists, bounded cache identities tied to frozen canonical SQL argument snapshots, frozen one-hop cache invalidation catalogs and bounded complete-batch clearing, explicit typed/bounded JSON codecs, named wire envelopes and bounded ordered historical codec reads with single-pass migration decisions, bounded synchronous L2 cache single-flight, explicit source absence and actual draining, a Redis Hash backend with explicit field TTL policy, frozen catalogs, logical call, database attempt and independent stream observations, frozen slow thresholds, explicit bounded slow SQL and execution error notification policies, bounded structured metric sources, Prometheus text and an explicit neutral metric bridge; no database or transaction ownership |
| [nametrics-core](nametrics-core/README.md) | `nasa/nametrics-core` | Fixed metric catalogs and label domains, deployment identity, preallocated instruments, bounded snapshots and encoding, and managed sampling of process, filesystem, Linux interface, and cgroup resources |
| [natelemetry](natelemetry/README.md) | `nasa/natelemetry` | W3C Trace Context, trace sampling flags, and propagation across Web and outbound HTTP |
| [nametrics-http](nametrics-http/README.md) | `nasa/nametrics-http` | Prometheus GET/HEAD scraping and fixed-endpoint Remote Write with Bearer authentication, bounded concurrency and payloads, ordered retries, and draining |
| [nametrics-platform](nametrics-platform/README.md) | `nasa/nametrics-platform` | Independent deployment ownership, per-instance Prometheus DNS discovery, and Kubernetes PodMonitor resource plans |
| [nanotify-core](nanotify-core/README.md) | `nasa/nanotify-core` | Channel-neutral bounded immutable notifications, frozen deployment identity, stable failures, explicit safe retry evidence, finite host budgets, an optional once-installed process entry and a bounded notification queue with frozen routes, unique completion observation and complete neutral metric Reader; business supplies its notification service adapter |
| [namapper](namapper/README.md) | `nasa/namapper` | Typed MySQL collections and first-row/scalar queries, explicit collection, first-row and scalar caching with frozen SQL bindings, UTC microsecond timestamps, calendar dates, wall-clock times, checked JSON values and ambient transaction bypass, synchronous scoped result streams, auto/mandatory/never query connection selection, mandatory DML commands, explicit bounded post-commit cache invalidation with independent results, scoped scanning, exclusive original transaction connection slots with immediate busy refusal and complete acquisition observations, actual qualification rejection counters and an independent metric reader, unsigned results, database attempts, stream first-row/consumer occupancy observations, slow execution counters, bounded slow SQL and execution error notifications from actual terminals, structured metric sources and bounded Prometheus text, actual cache event readers, independent cache metrics and a neutral bridge; no pool or implicit transaction creation |
| [namapper-pgsql](namapper-pgsql/README.md) | `nasa/namapper-pgsql` | Typed PostgreSQL collections, first-row/scalar queries, explicit collection, first-row and scalar caching with frozen SQL bindings, UTC microsecond timestamps, calendar dates, wall-clock times, checked JSON values and ambient transaction bypass, synchronous scoped result streams and DML commands, pq/pgx drivers, auto/mandatory/never query connection selection, mandatory write commands, actual prepared binds, scoped scanning, explicit bounded post-commit cache invalidation with independent results, exclusive original transaction connection slots with immediate busy refusal and complete acquisition observations, actual qualification rejection counters and an independent metric reader, affected-row gates, database attempts, stream first-row/consumer occupancy observations, slow execution counters, bounded slow SQL and execution error notifications from actual terminals, structured metric sources and bounded Prometheus text, actual cache event readers, independent cache metrics and a neutral bridge; no pool or automatic transaction creation |
| [namapper-sqlite](namapper-sqlite/README.md) | `nasa/namapper-sqlite` | Typed readonly row and single-column collections, required and optional first-row queries bound to the original SQLite source and static catalog, synchronous buffered consumption, mandatory DML commands and typed RETURNING with direct and total change limits, native window snapshots, logical call statistics, independent readonly readers and independent logical/native Prometheus export and neutral metric sources, structured binds, auto/mandatory/never query propagation, mapping and logs inside the original execution domain, sealed row access and failure protection; no pool or automatic transaction creation |
| [namigrate](namigrate/README.md) | `nasa/namigrate` | MySQL migration gate on the original session, frozen SQLx scripts, explicit Apply with dirty protection, commit-unknown facts, confirmed lower bounds and actual cleanup |
| [namigrate-pgsql](namigrate-pgsql/README.md) | `nasa/namigrate-pgsql` | PostgreSQL migration gate with an exact schema and session lock, transactional Apply, three-state nontransactional completion evidence, fixed phase budgets, confirmed counts and unknown outcomes, bounded history and actual cleanup |
| [naidempotency](naidempotency/README.md) | `nasa/naidempotency` | Request fingerprints, execution leases, four outcomes, bounded in-memory replay, MySQL/PostgreSQL persistence in the business transaction and bounded Redis replay with TTL |
| [naoutbox-core](naoutbox-core/README.md) | `nasa/naoutbox-core` | Stable event IDs, trusted tenant attribution, bounded in-memory queue, ordered successful prefixes, unconfirmed delivery responsibility, local commit wakeups, archive receipt confirmation, immutable channel-route, tenant-quota and retention-policy candidates |
| [nainbox-core](nainbox-core/README.md) | `nasa/nainbox-core` | Transactional consumption deduplication contracts, stable composite identities, committed applied or duplicate outcomes, continued redelivery for uncertain commits and failed rollbacks, and immutable retention policies bounded by redelivery horizons |
| [nainbox-mysql](nainbox-mysql/README.md) | `nasa/nainbox-mysql` | Durable markers in the original MySQL transaction, target-primary and exact locked duplicate evidence, generic Process with confirmed commits, owner-locked retention bounded by the redelivery horizon and actual draining |
| [nainbox-pgsql](nainbox-pgsql/README.md) | `nasa/nainbox-pgsql` | Durable consumption markers in the original PostgreSQL transaction, named primary conflicts with exact duplicate evidence, generic Process with confirmed commits, owner-locked retention bounded by the redelivery horizon and actual draining |
| [naaudit](naaudit/README.md) | `nasa/naaudit` | Immutable structured audit facts, bounded canonical JSON, shared Outbox mapping, bounded synchronous acceptance and transactional audit contracts |
| [naaudit-mysql](naaudit-mysql/README.md) | `nasa/naaudit-mysql` | Audit Outbox writes in the original MySQL transaction, rollback-only refusals, trusted tenant attribution and actual completion |
| [naaudit-pgsql](naaudit-pgsql/README.md) | `nasa/naaudit-pgsql` | Audit Outbox writes in the original PostgreSQL transaction, rollback-only refusals, trusted tenants and native commit outcomes |
| [naoutbox-mysql](naoutbox-mysql/README.md) | `nasa/naoutbox-mysql` | MySQL event append within the original transaction, tenant in-flight quotas with atomic release, frozen lane routing and independently ordered lane dispatch, exact successful-prefix acknowledgement, explicit dead-letter budgets, terminal retention gated by receipts and approval, durable backlog observations, local commit wakeups and uncertain outcome evidence |
| [naoutbox-pgsql](naoutbox-pgsql/README.md) | `nasa/naoutbox-pgsql` | PostgreSQL event append within the original transaction, tenant in-flight quotas with atomic release, frozen lane routing and exact duplicate checks, independent lane lease fencing, aggregate rotation with head-event order protection, atomic successful-prefix acknowledgement, explicit dead-letter budgets, terminal retention under independent fencing, durable backlog observations and local commit wakeups |
| [nasaga-runtime](nasaga-runtime/README.md) | `nasa/nasaga-runtime` | Saga HTTP client, raw payloads, start, query, audit, and instance administration |
| [nadis](nadis/README.en.md) | `nasa/nadis` | Redis batching, locks, election, IDs and partition/search subpackages |
| [RedisJob](nadis/job/README.en.md) | `nasa/nadis/job` | Durable ordinary and Fanout jobs, node supervision, assignment and leases, receipt and index recovery, and reconciliation of unresolved outcomes |
| [cacheable](cacheable/README.md) | `nasa/cacheable` | Typed local cache, L1/L2, managed Hash caches and invalidation |
| [naauthz](naauthz/README.md) | `nasa/naauthz` | Bounded route scopes and atomic policy updates, frozen coverage gates, same-request principal/policy snapshots and bounded fail-closed object authorization; explicit naweb integration, no token authentication |
| [nauth-oauth](nauth-oauth/README.md) | `nasa/nauth-oauth` | Bounded RSA keys, owned serial refresh, metadata discovery, atomic last-good rotation and actual verification freshness gates; explicit naweb/napp integration |
| [naweb](naweb/README.md) | `nasa/naweb` | Explicit HTTP routes, RS256 and bounded trusted-provider Bearer authentication, media and static authorization, download/cache headers and trusted proxy IP extraction |
| [nagrpc](nagrpc/README.md) | `nasa/nagrpc` | gRPC service registration, pre-binding, health, TLS and mTLS, scoped reflection, shared RPC limits, and handler drain |
| [nanacos](nanacos/README.md) | `nasa/nanacos` | Scoped Nacos naming queries, ephemeral registration, renewal, and deregistration |
| [nadisc](nadisc/README.md) | `nasa/nadisc` | Scoped discovery evidence, freshness, revocation, and submission admission |
| [nadisc-consul](nadisc-consul/README.md) | `nasa/nadisc-consul` | Consul consistent health discovery, datacenter scoping, and ACL completeness |
| [naopenapi](naopenapi/README.md) | `nasa/naopenapi` | Bounded deterministic OpenAPI 3.1 with explicit schemas, parameters and responses; naweb binds the original directory and policy generation, napp exposes a minimal managed document resource |
| [natx-sqlite](natx-sqlite/README.md) | `nasa/natx-sqlite` | Linux/macOS file authority, bounded pool, SQL, transactions, storage pressure, fixed maintenance, independent backups and restore to a new file; Mapper not yet exposed |
| [hystrix](hystrix/README.md) | `nasa/hystrix` | Concurrency isolation, wait timeouts and metrics stream |
| [naws](naws/README.md) | `nasa/naws` | TCP/WebSocket/Socket.IO and Redis notification |
| [naws-proto](naws-proto/README.md) | `nasa/naws-proto` | Message and control-schema codecs, plus bounded FAST_FIXED primitive layout plans |
| [nabase](nabase/README.md) | `nasa/nabase` | Response envelopes, date utilities and a [shared HTTP/service discovery client](nabase/httpclient/README.md) |
| [nalog](nalog/README.md) | `nasa/nalog` | slog, optional business task identities from context, rolling files and level configuration |
| [nanum](nanum/README.md) | `nasa/nanum` | Bounded fixed-point arithmetic, Decimal and rounding |
| [ncrypto](ncrypto/README.md) | `nasa/ncrypto` | NC2 authenticated encryption, read-only NC1, signatures, encoding and compatibility tools |
| [naimg](naimg/README.md) | `nasa/naimg` | Image resizing, compression and encoding |
| [naobject](naobject/README.md) | `nasa/naobject` | S3/local files, chunked uploads and video frames |

See [partition consumption](nadis/docs/partition.md) for public handler registration, frozen routes, capacity shared across consumer groups and shutdown ownership, [Snowflake](nadis/SNOWFLAKE.md) for non-reusing IDs, and [grouped cache](cacheable/GROUPED_CACHE.md) for atomic positive field TTL.

[napp OAuth resource binding](napp/README.md) supports frozen configuration plans for static JWKS, a fixed remote URL or metadata discovery, with explicit Bearer authorization routes in the same application. Source dependencies remain until verification, resource logs and HTTP calls actually exit.

Managed discovery gives each application its own discovery connections and registration lifecycle. Managed Consul HTTP registrations publish the bound listener, and startup completes after the registry confirms the required instances. Nacos registrations use HTTP or gRPC plans from the same configuration snapshot. See [managed discovery](napp/README.md#多注册中心统一发现).

## Operational and security boundaries

The host injects credentials and configurations, owns external clients and wires shutdown. napp supports local candidate preparation, installation, publication, resource draining and an explicitly wired automatic file source driver. The host wires health routes and can use the managed napp component to aggregate business and system metrics for scraping and pushing. natelemetry exports spans through a bounded queue and an OTLP/HTTP collector sink. hystrix is isolation rather than a circuit breaker. FixedPlan supports nonnullable FAST_FIXED primitives; built-in schemas with reference fields still reject this mode. Frame limits are not a process memory budget. Local Redis lock numbering is not durable data-plane fencing. Image/file inputs need host resource and path limits. NC2 uses Argon2id/AES-256-GCM with optional AAD; NC1 is read-only and compatibility cryptography retains its separate formats. KDF calls are synchronous; the host limits aggregate in-flight work and owns key lifecycles and secret cleanup beyond buffers held by this package.

[Managed capabilities](docs/managed-capabilities.md), [deployment](docs/deployment.md), [operations](docs/operations.md), [Saga integration](docs/saga-production.md) and [delivery boundaries](docs/release-checklist.md) are Chinese. [Security policy](SECURITY.en.md) is available in English.

## License

Dual-licensed under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option. See [LICENSE](LICENSE).
