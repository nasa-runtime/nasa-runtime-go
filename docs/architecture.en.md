# Architecture

[中文](architecture.md) | [English](architecture.en.md)

## Purpose and layers

The Go components separate resource preparation, business admission, actual execution and shutdown responsibility. Startup failures occur before admission. A waiter timing out does not release resources still in use. Components work independently or through explicit napp Components.

napp owns the dependency plan, shared Gate and named Handles. nabudget bounds time/capacity; napart.Runner executes fixed local partitions; nasched produces trigger attempts. natx owns local SQL transactions, while nadis/partition manages Redis claims, execution and acknowledgements. naweb, naws, cacheable and hystrix require their own integration. nasaga-runtime is an HTTP client for an existing Saga service, not a Go orchestrator or participant.

## Lifecycle

```text
Freeze plan → Prepare dependencies → Start components → Open shared Gate
Stop/failure → Close Gate → StopAdmission → Drain → Revoke borrows → Close
```

Shutdown runs in reverse dependency order and retains dependencies until real responsibility ends. Start completion for one component is not application readiness. Ordinary goroutines, listeners and third-party clients are not automatically managed.

Provide/Lookup bind type, direct dependency and application generation. Handle.Use retains a synchronous borrow; one owner retains Close. Escaping raw clients or launching unowned work bypasses that contract.

## Admission and external facts

Accepted work, callback completion, remote commit and delivery of the response are different facts. Cancellation cannot prove no side effect occurred. Runner capacity includes queued and running work. Its order is local partition order; Redis consumption adds claim epochs, topic/event buckets and ACK responsibility. Schedules are local trigger attempts, not durable jobs.

natx REQUIRED nesting shares a physical transaction; cross-source access is rejected and nested failure makes it rollback-only. COMMIT errors remain Unknown and never replay the closure. AfterCommit runs only after confirmed commit and connection return; notification errors do not undo the business commit. Notifications are in memory, not an Outbox.

Cache invalidation does not prevent late refill. GroupedCache atomically installs positive field TTL, which bounds one refill rather than providing strong consistency. Do not publish uncommitted data to shared caches.

Saga Start preserves frozen identity and raw Payload. Unknown remains until a matching authoritative receipt confirms creation. No local durable Outbox, orchestrator, participant transaction adapter or automatic recovery is included.

## RedisJob runtime

Ordinary jobs advance from schedule shards through Worker Streams. Fanout creation turns an executor snapshot into shards and targeted inbox entries. Targets confirm durable acceptance, then obtain local capacity and a lease for the current assignment. A mixed node shares registration, a heartbeat and total execution capacity. Bounded scans use durable receipt, Ready, root-watch and lease indexes to resume work after missed notifications.

An expired hint preserves confirmed acceptance. An independent source failure goes to supervision. An uncertain write preserves its pending intent. The host owns definitions, new Fanout requests and external clients. Handler side effects require business idempotency and fencing enforced by the downstream system. [Configuration, outcomes and shutdown](../nadis/job/README.en.md)

## Outbound HTTP and service discovery

[nabase/httpclient](../nabase/httpclient/README.md) shares explicitly named transports between ordinary URLs and service discovery calls, with one timeout and bounded bodies and actual concurrency. User-Agent defaults to nasa-runtime-go while explicit business values win. The component does not follow redirects or retry. Internal discovery failures and empty sets never fall back to DNS. AdmissionDiscovery can submit one bounded transport operation within the source owner's revocation boundary; later revocation does not erase accepted work. Client.Close stops admission and waits for encoding, network I/O, decoding, both body closures and logs, then cleans up only its owned pool. Existing napp Components provide explicit lifecycle wiring. [naweb](../naweb/README.md) provides separate download/cache headers and trusted proxy metadata rules.

## Configuration and operations

Go uses constructor arguments and host wiring, without the Rust unified YAML, discovery or secret-rotation catalogs. Names do not establish feature or wire equivalence. Owners expose separate snapshots, counters and error classes. The host can connect supported fixed-domain readers to nametrics-core and mount a bounded Prometheus endpoint through nametrics-http; Mapper also provides direct text export and an independent cache metric source. Exporters and routes require explicit host wiring. OTLP export is not provided.

Readiness combines admission and critical-resource evidence. Shutdown deadlines bound observation, not responsibility. Pending dependencies remain open until drain succeeds. Recovery must use persistent facts and original identity; changing identity or deleting a ledger does not resolve uncertainty.

Detailed [managed contracts](managed-capabilities.md), [operations](operations.md) and [Saga guidance](saga-production.md) are currently Chinese.

FileConfigDriver connects bounded file observation and coalesced rescan tickets to FileConfigReloader. Candidate installation waits for the application Gate. Source observations, desired views, target application status and rescan acknowledgement remain separate facts. Shutdown waits for the driver and observer before draining resources retained by the reloader.
