# nasa-runtime-go

[中文](README.md) | [English](README.en.md)

**Explicit lifecycle, bounded execution and infrastructure components for Go server applications.**

The project separates resource preparation, business admission, actual execution and shutdown responsibility. Startup failures occur before admission; waiter timeouts do not release capacity still in use. SQL commit uncertainty, Redis acknowledgements and Saga start outcomes preserve their own evidence boundaries.

The documentation and component organization follow the Rust project, while APIs and supported features follow the Go source. Go uses explicit construction and wiring, with typed MySQL and PostgreSQL Mapper queries, write commands, parameterized caching and observation APIs. Unified YAML/feature assembly, Mapper macros, SQLite Mapper, Kafka, RedisJob and a complete Saga server are not provided. Each component documents its current scope; shared names do not establish full equivalence.

| Start here | English | 中文 |
| --- | --- | --- |
| Run a task service | [Quickstart](docs/quickstart.en.md) | [快速开始](docs/quickstart.md) |
| Understand boundaries | [Architecture](docs/architecture.en.md) | [架构](docs/architecture.md) |
| Integrate an application | [Integration](docs/migration.en.md) | [接入](docs/migration.md) |
| Contribute | [Contributing](CONTRIBUTING.en.md) | [贡献](CONTRIBUTING.md) |

This is an independent open-source project, unaffiliated with, unsponsored by and not endorsed by the United States National Aeronautics and Space Administration. See [NOTICE](NOTICE).

## Core architecture

```text
Explicit plan → Prepare resources → Start control loops → Open shared Gate
Admission → Capacity permit → Queue/execute → Real outcome → Release permit
Stop → Close admission → Stop triggers → Drain actual work → Close dependencies
```

napp owns the dependency graph and resources, nabudget bounds deadlines/capacity, napart.Runner preserves local partition order, and nasched provides triggers. Standalone use leaves lifecycle integration to the host.

Transactions cover one database domain. AfterCommit is in memory, caches are disposable copies, and the Saga client talks to an external coordinator. The MySQL and PostgreSQL idempotency adapters support durable records within their respective business transaction; the in-memory store is process-local. Other crash recovery, Inbox/Outbox and data-plane fencing require their own persistent protocols.

## Dependency and imports

Use Go 1.26.4 or newer. The current module path is `nasa`; source consumers use `replace nasa => ../nasa-runtime-go`. No downloadable versioned GitHub module is assumed. The root package documents the module without re-exporting subpackage APIs. Package identifiers for nasaga-runtime and naws-proto are `nasaga_runtime` and `naws_proto`.

## Components

Detailed component references below are currently Chinese.

| Component | Import | Current capability |
| --- | --- | --- |
| [napp](napp/README.md) | `nasa/napp` | Dependency plans, admission, shared absolute shutdown deadlines, one-shot business shutdown tasks and fair child budgets, single Service runs, lifecycle phase diagnostics and independent cleanup observation, first stop causes and stop requests without I/O, bounded process signals with explicit graceful and forced exit policies, dynamic dependency readiness and expiry checks, static Service task supervision, finite Batch workloads, Service hook registration, managed business resources, managed tasks and dynamic shutdown tasks, conditional initializer factories, three-phase barriers, initializer cleanup registration and reverse cleanup, typed initializer resources, Hosted task staging and readiness registration, resource handles, named SQL transaction, dedicated session and ordinary pool resource lifecycle adapters, fixed-domain metric reader and HTTP route borrows with retirement binding, managed metric endpoint assembly, immutable deployment identity configuration projection, same-snapshot notification and complete observability identity reuse, frozen application startup notification defaults with same-snapshot rule assembly, same-generation Bearer material adaptation and frozen scrape configuration plans, frozen sources, secret declarations, independent bootstrap authority and provider set retirement, material generations from configuration, frozen environments, confined files and providers, scoped request views with bounded atomic generation changes, file and material content reload with serial periodic refresh, candidate preparation, atomic views and draining; frozen notification provider references and dispatcher budget plans, controlled named notifier registration, sealed directories and single notification delivery with a total deadline and safe retries, an explicitly owned bounded notification dispatcher with real shutdown draining, a same-queue startup runtime, Service notifier registration with delivery after the shared ready barrier, unified slow SQL, execution error and pool-acquisition notification rules with one original provider plan and Mapper route binding in the original Prepare scope with MySQL and PostgreSQL client assembly from the original SQLSource, frozen pool-acquisition alert configuration with active provider references, and original-pool alert binding to the same Service during SQL source preparation |
| [naml](naml/README.md) | `nasa/naml` | Confined file reads and evidence revalidation, frozen profiles, local imports, managed source polling, strict JSON/YAML/TOML, bounded merging, environment overlays, typed binding and explicit redacted projections |
| [nasecret](nasecret/README.md) | `nasa/nasecret` | Bounded decoding from Readers, confined files and providers, Vault/OpenBao KV v2, actual closure and buffer clearing, generation snapshots, scoped reads and retirement, change comparison, explicit consumer batch rotation and destruction |
| [nabudget](nabudget/README.md) | `nasa/nabudget` | Request deadlines and execution capacity |
| [napart](napart/README.md) | `nasa/napart` | Fixed local partitions, bounded admission and outcomes |
| [nasched](nasched/README.md) | `nasa/nasched` | One-shot, periodic, cron and time-wheel scheduling |
| [natx](natx/README.md) | `nasa/natx` | Local SQL transactions, named sources, transaction qualification before connection acquisition, explicit seven-category connection rejection counters, actual transaction-scope refusal recording and an independent metric reader, managed exclusive scopes on existing transaction connections with actual slot acquisition observation, after-commit notifications, PostgreSQL commit evidence, bounded dedicated sessions, scoped prepared queries with healthy pool reuse, structured transactions on the original connection, draining of underlying pgx cleanup, and source-bound nonblocking alerts at actual pool acquisition timeout endpoints |
| [namigrate-core](namigrate-core/README.md) | `nasa/namigrate-core` | Bounded migration metadata, immutable history comparisons, dirty/checksum gates and frozen mode/lock budgets; no database execution |
| [namapper-core](namapper-core/README.md) | `nasa/namapper-core` | Checked pagination, borrowed batches, structured PostgreSQL/MySQL binds, dialect-specific trim/where/set, ordering allowlists, bounded cache identities tied to frozen canonical SQL argument snapshots, frozen one-hop cache invalidation catalogs and bounded complete-batch clearing, explicit typed/bounded JSON codecs, named wire envelopes and bounded ordered historical codec reads with single-pass migration decisions, bounded synchronous L2 cache single-flight, explicit source absence and actual draining, a Redis Hash backend with explicit field TTL policy, frozen catalogs, logical call, database attempt and independent stream observations, frozen slow thresholds, explicit bounded slow SQL and execution error notification policies, bounded structured metric sources, Prometheus text and an explicit neutral metric bridge; no database or transaction ownership |
| [nametrics-core](nametrics-core/README.md) | `nasa/nametrics-core` | Frozen metric definitions, fixed label domains and deployment identity projection, complete budgets and namespace audits, preallocated counter/gauge/histogram recorders, validated and grouped snapshots, bounded Prometheus text and explicit bounded synchronous collection; no automatic polling or listeners |
| [nametrics-http](nametrics-http/README.md) | `nasa/nametrics-http` | Explicitly mounted GET/HEAD metric endpoint, optional fixed Bearer access, complete response budgets, actual collection/write/log concurrency responsibility, explicit admission stop and draining, and bounded events; host owns listeners and reader shutdown |
| [nanotify-core](nanotify-core/README.md) | `nasa/nanotify-core` | Channel-neutral bounded immutable notifications, frozen deployment identity, stable failures, explicit safe retry evidence, finite host budgets, an optional once-installed process entry and a bounded notification queue with frozen routes, unique completion observation and complete neutral metric Reader; business supplies its notification service adapter |
| [namapper](namapper/README.md) | `nasa/namapper` | Typed MySQL collections and first-row/scalar queries, explicit collection, first-row and scalar caching with frozen SQL bindings, UTC microsecond timestamps, calendar dates, wall-clock times, checked JSON values and ambient transaction bypass, synchronous scoped result streams, auto/mandatory/never query connection selection, mandatory DML commands, explicit bounded post-commit cache invalidation with independent results, scoped scanning, exclusive original transaction connection slots with immediate busy refusal and complete acquisition observations, actual qualification rejection counters and an independent metric reader, unsigned results, database attempts, stream first-row/consumer occupancy observations, slow execution counters, bounded slow SQL and execution error notifications from actual terminals, structured metric sources and bounded Prometheus text, actual cache event readers, independent cache metrics and a neutral bridge; no pool or implicit transaction creation |
| [namapper-pgsql](namapper-pgsql/README.md) | `nasa/namapper-pgsql` | Typed PostgreSQL collections, first-row/scalar queries, explicit collection, first-row and scalar caching with frozen SQL bindings, UTC microsecond timestamps, calendar dates, wall-clock times, checked JSON values and ambient transaction bypass, synchronous scoped result streams and DML commands, pq/pgx drivers, auto/mandatory/never query connection selection, mandatory write commands, actual prepared binds, scoped scanning, explicit bounded post-commit cache invalidation with independent results, exclusive original transaction connection slots with immediate busy refusal and complete acquisition observations, actual qualification rejection counters and an independent metric reader, affected-row gates, database attempts, stream first-row/consumer occupancy observations, slow execution counters, bounded slow SQL and execution error notifications from actual terminals, structured metric sources and bounded Prometheus text, actual cache event readers, independent cache metrics and a neutral bridge; no pool or automatic transaction creation |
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
| [nasaga-runtime](nasaga-runtime/README.md) | `nasa/nasaga-runtime` | Saga HTTP client, raw Payload and Start/Get/Query/Audit |
| [nadis](nadis/README.md) | `nasa/nadis` | Redis batching, locks, election, IDs and partition/search subpackages |
| [cacheable](cacheable/README.md) | `nasa/cacheable` | Typed local cache, L1/L2, managed Hash caches and invalidation |
| [naauthz](naauthz/README.md) | `nasa/naauthz` | Bounded route scopes and atomic policy updates, frozen coverage gates, same-request principal/policy snapshots and bounded fail-closed object authorization; explicit naweb integration, no token authentication |
| [nauth-oauth](nauth-oauth/README.md) | `nasa/nauth-oauth` | Bounded RSA keys, owned serial refresh, metadata discovery, atomic last-good rotation and actual verification freshness gates; explicit naweb/napp integration |
| [naweb](naweb/README.md) | `nasa/naweb` | Explicit HTTP routes, RS256 and bounded trusted-provider Bearer authentication, media-type wrappers and static authorization with a frozen coverage contract |
| [naopenapi](naopenapi/README.md) | `nasa/naopenapi` | Bounded deterministic OpenAPI 3.1 with explicit schemas, parameters and responses; naweb binds the original directory and policy generation, napp exposes a minimal managed document resource |
| [natx-sqlite](natx-sqlite/README.md) | `nasa/natx-sqlite` | Linux/macOS private file authority, bounded native pool, single-statement SQL, synchronous connection borrowing and actual drain; ambient transactions/Mapper not yet exposed |
| [hystrix](hystrix/README.md) | `nasa/hystrix` | Concurrency isolation, wait timeouts and metrics stream |
| [naws](naws/README.md) | `nasa/naws` | TCP/WebSocket/Socket.IO and Redis notification |
| [naws-proto](naws-proto/README.md) | `nasa/naws-proto` | Message and control-schema codecs, plus bounded FAST_FIXED primitive layout plans |
| [nabase](nabase/README.md) | `nasa/nabase` | Response envelopes and nabase/date utilities |
| [nalog](nalog/README.md) | `nasa/nalog` | slog, optional business task identities from context, rolling files and level configuration |
| [nanum](nanum/README.md) | `nasa/nanum` | Bounded fixed-point arithmetic, Decimal and rounding |
| [ncrypto](ncrypto/README.md) | `nasa/ncrypto` | NC2 authenticated encryption, read-only NC1, signatures, encoding and compatibility tools |
| [naimg](naimg/README.md) | `nasa/naimg` | Image resizing, compression and encoding |
| [naobject](naobject/README.md) | `nasa/naobject` | S3/local files, chunked uploads and video frames |

See [partition consumption](nadis/docs/partition.md) for public handler registration, frozen routes, capacity shared across consumer groups and shutdown ownership, [Snowflake](nadis/SNOWFLAKE.md) for non-reusing IDs, and [grouped cache](cacheable/GROUPED_CACHE.md) for atomic positive field TTL.

[napp OAuth resource binding](napp/README.md) supports frozen configuration plans for static JWKS, a fixed remote URL or metadata discovery, with explicit Bearer authorization routes in the same application. Source dependencies remain until verification, resource logs and HTTP calls actually exit.

## Operational and security boundaries

The host injects credentials and configurations, owns external clients and wires shutdown. napp supports local candidate preparation, installation, publication, resource draining and an explicitly wired automatic file source driver; health routes remain host-wired, and metrics use explicit nametrics-core and nametrics-http wiring. Automatic metric polling and OTLP export are not provided. hystrix is isolation rather than a circuit breaker. FixedPlan supports nonnullable FAST_FIXED primitives; built-in schemas with reference fields still reject this mode. Frame limits are not a process memory budget. Local Redis lock numbering is not durable data-plane fencing. Image/file inputs need host resource and path limits. NC2 uses Argon2id/AES-256-GCM with optional AAD; NC1 is read-only and compatibility cryptography retains its separate formats. KDF calls are synchronous; the host limits aggregate in-flight work and owns key lifecycles and secret cleanup beyond buffers held by this package.

[Managed capabilities](docs/managed-capabilities.md), [deployment](docs/deployment.md), [operations](docs/operations.md), [Saga integration](docs/saga-production.md) and [delivery boundaries](docs/release-checklist.md) are Chinese. [Security policy](SECURITY.en.md) is available in English.

## License

Dual-licensed under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option. See [LICENSE](LICENSE).
