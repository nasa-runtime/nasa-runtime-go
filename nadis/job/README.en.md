# RedisJob durable task runtime

[中文](README.md) | [English](README.en.md)

`nasa/nadis/job` runs durable ordinary jobs and targeted Fanout for Go applications. Multiple executors share Redis task state, leases and recovery indexes. Ordinary jobs reach workers through Streams. Fanout creates shards for a snapshot of compatible executors and delivers work to targeted inboxes. A node admits work after registration, the first heartbeat and any required subscription acknowledgments. Durable indexes let it resume work when a Pub/Sub hint is lost.

## Runtime architecture

```text
Host declares source, layout, definitions and handlers → confirm configuration
Ordinary job → schedule shard → Worker Stream → claim lease → handler → durable result
Fanout root → executor snapshot → shard and inbox → durable receipt → capacity and claim → handler
Receipt, Ready, root-watch and lease indexes → bounded scans → recheck and advance durable state
```

Redis stores the facts that authorize delivery and execution. A Fanout notification points to a shard. The target verifies the current assignment and records acceptance before requesting local capacity. The claim grants a lease tied to the owner and attempt token. Concurrent executors resolve claims and state transitions through Redis time, current identity checks and atomic same-slot scripts. Operations across ordinary and Fanout slots proceed through individual confirmations.

Call `Execution.Checkpoint()` before handler effects and use business idempotency and fencing enforced by the external system. A local lease is bounded by the original authority and a conservative local deadline. A renewal must be adopted before the previous window expires. After the handler and its in-flight control calls exit, the executor can submit the result under the applicable authority.

`RuntimeNode` supports ordinary workers, Fanout workers or both. A mixed node shares one registry, one heartbeat and one total capacity budget. Per-worker capacity, physical task identity and unresolved task and heartbeat outcomes retain their own scope. The host submits new Fanout requests, owns definitions and borrowed Redis clients, and reconciles unresolved intents.

## Backend and configuration

- Raw source names may contain up to 1,024 bytes. Canonical IDs are limited to 128 ASCII characters. Use `primary` for the default source. Case variants of `primary`, all names ending in `RedisProxy` regardless of suffix case, and lowercase `default` are reserved. Registration rejects these names without reassigning existing keys.
- Pass the original source name to `job.NewSources` and `job.NewKeyspace`. Both trim only ordinary ASCII spaces and reject control characters anywhere, including tabs, newlines, NUL and DEL. Keep `NormalizeName` for general names. `Sources.Source` looks up the canonical ID exactly. Use the same ID in Java and Rust, such as `primary` or `archive`.
- `job.NewSources` requires a borrowed `*redis.Client` or `*redis.ClusterClient`, `ContextTimeoutEnabled: true` and positive `DialTimeout`, `ReadTimeout`, `WriteTimeout` and `PoolTimeout`. Use `MaxRetries: -1` when constructing either client. For Cluster also set `MaxRedirects: -1` and `DisableRoutingPolicies: true`, keep the standard node factory, and leave `ReadOnly`, `RouteByLatency` and `RouteRandomly` disabled. Keep the client's options and hooks stable for the duration of the borrow.
- `Source.NewLayout` fixes the namespace, schedule shard count, Fanout bucket count, protocol version, dispatch group and Pub/Sub mode. `Layout.Confirm` establishes or compares the durable layout marker. `Layout.NewRuntimeProfile` freezes `RuntimeConfig`. `RuntimeProfile.Confirm` verifies the same-slot runtime marker after the base layout is confirmed. Use `job.DefaultRuntimeConfig()` as a starting point. Check executor and handler capacity, heartbeat and lease timing, scan bounds, retention and Fanout waits together. The source's `MaxInFlight` bounds Redis calls independently of worker capacity.
- `RuntimeProfile.ProbeCapabilities` verifies a single endpoint or every primary in a complete Cluster slot map. It requires `ROLE` and batched `COMMAND INFO` for the commands needed by the declared mode. Command names are compared as ASCII without regard to case. A direct endpoint may return the two-field primary reply used by Dragonfly. A Cluster primary must return a nonnegative replication offset, and the slot map must stay consistent throughout the probe. See the [capability reference](README.md#只读命令元数据探测) for metadata, shapes and ACL requirements.
- On Dragonfly, enable `--default_lua_flags=allow-undeclared-keys` for dynamically selected same-slot keys, with script atomicity enabled. Fanout reassignment and cleanup require `XINFO GROUPS` inside Lua transactions. Use Dragonfly 2.1.0 or newer, or a build with equivalent support. See the [Dragonfly deployment requirements](README.md#dragonfly-lua-执行策略).
- Select `job.PubSubSharded` for `SSUBSCRIBE` and `SPUBLISH`, or `job.PubSubBroadcast` for `SUBSCRIBE` and `PUBLISH`. Each configured Fanout bucket uses one connection for its notification and receipt channels. An actual subscription supports up to `job.MaxFanoutSubscriptionBuckets` (64) buckets. All channel acknowledgments must match the selected mode before the subscription can be used.

## Prepare and run a node

Prepare each source from the host's deployment configuration. Create a startup ID unique to the current process start and retain a stable application and instance identity across restarts. The ordinary-only example below takes an already configured direct Redis client. Give the preparation call a live context with at most 30 seconds remaining. The example registers a periodic job with an explicit first firing time.

```go
package example

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
	"nasa/nadis/job"
)

// PrepareJobNode 业务作用：确认一个来源的普通周期任务，并绑定当前启动代次的 Handler。
// 参数说明：
// - ctx：覆盖来源确认和任务登记的有界启动期限。
// - client：宿主持有、已配置期限和禁用命令重试的 Redis 客户端。
// - instanceID：应用内跨启动稳定且唯一的节点名。
// - startupID：本次进程启动的唯一标识。
// 返回：已准备的单生命周期节点，登记或配置失败时返回错误并保留服务端已确认事实。
func PrepareJobNode(ctx context.Context, client *redis.Client, instanceID, startupID string) (*job.RuntimeNode, error) {
	sources, err := job.NewSources([]job.SourceConfig{
		{
			Qualifier:   "primary",
			Client:      client,
			MaxInFlight: 16,
		},
	})
	if err != nil {
		return nil, err
	}
	source, err := sources.Source("primary")
	if err != nil {
		return nil, err
	}
	layout, err := source.NewLayout(job.LayoutConfig{
		Namespace:         "billing",
		ShardCount:        7,
		FanoutBucketCount: 11,
		ProtocolVersion:   1,
		DispatchGroup:     "billing-workers",
		PubSubMode:        job.PubSubBroadcast,
	})
	if err != nil {
		return nil, err
	}
	profile, err := layout.NewRuntimeProfile(job.DefaultRuntimeConfig())
	if err != nil {
		return nil, err
	}
	if err := profile.Confirm(ctx); err != nil {
		return nil, err
	}
	if _, err := profile.ProbeCapabilities(ctx); err != nil {
		return nil, err
	}
	keyspace, err := layout.Keyspace()
	if err != nil {
		return nil, err
	}
	config := job.DefaultDefinitionConfig("wallet-sweep")
	config.WorkerName = "wallet-sweep"
	config.SchemaID = "wallet-sweep"
	config.FixedRateMillis = 30_000
	definition, err := keyspace.NewDefinition(config)
	if err != nil {
		return nil, err
	}
	firstFire := time.Now().Add(30 * time.Second).UnixMilli()
	if _, err := layout.Register(ctx, definition, firstFire); err != nil {
		return nil, err
	}
	identity, err := job.NewExecutorIdentity("billing", instanceID, startupID)
	if err != nil {
		return nil, err
	}
	declaration, err := profile.NewExecutorDeclaration(identity, definition)
	if err != nil {
		return nil, err
	}
	return profile.NewRuntimeNode([]job.HandlerBinding{
		{
			Declaration: declaration,
			Handler:     sweep,
		},
	}, nil, 1, 0)
}

// sweep 业务作用：在当前任务租约有效时交付此示例的业务结果。
// 参数说明：
// - execution：执行器已确认的本次任务上下文。
// 返回：权威仍有效时交付成功结果，否则交由执行器收口。
func sweep(_ context.Context, execution *job.Execution) (*job.Outcome, error) {
	if err := execution.Checkpoint(); err != nil {
		return nil, err
	}
	return job.NewOutcome(job.ResultSuccess, "sweep completed")
}
```

For Fanout, bind `job.TriggerFanoutOnly` definitions and construct a plan with `profile.NewFanoutSubscriptionPlan(identity)`. Use `NewRuntimeNodeWithSubscriptionPlan` for node-owned sessions. For a borrowed session, call `Open` on the subscription and wait for all acknowledgments before handing it to `NewRuntimeNode`. Set each worker count to match the roles present. For regular deployment, retain an existing definition's scheduling state and use the original registration intent when resolving an uncertain registration. The example's first firing time is for initial registration. [Definition registration](README.md#共享定义登记)

Drive `node.Run` with the host's lifecycle context and observe readiness through `node.Snapshot()`. For a graceful stop, call `node.StopAdmission()` while the lifecycle context is still live, then observe `Run` and `Wait`. Accepted work drains under valid leases. When the host cancels the lifecycle context, the node requests cooperative cancellation and retains ownership until calls and handlers actually exit. After subscription and registry cleanup, the host can close borrowed resources once their users have exited. A timed-out `Wait` leaves the underlying ownership intact.

## Hint deadlines and write outcomes

Each admitted Fanout hint keeps its original node deadline. Pool waits and command I/O consume that window. Heartbeats refresh node authority and the windows of new hints. A later heartbeat leaves the current hint's deadline in place.

| Condition | Runtime outcome |
| --- | --- |
| The original hint expires during read-only lookup, shard projection, a Ready probe, a preflight or before the send gate | The worker ends that hint, keeps any confirmed receipt and continues servicing eligible hints. Durable scans can resume the work. |
| Managed accept or start confirms the ordinary root's wait deadline elapsed | The worker ends that hint and preserves the shard's existing facts. The ordinary root's waiting index continues to drive its closure. |
| The Redis pool times out before encoding an accept, start or capacity-deferral `EVAL` | The action returns `ErrSourceBusy`. A later durable scan can pick up the hint. If the caller's deadline expires first, the outcome follows the deadline that expired. |
| An independent RPC or socket deadline expires first, or an actual source or protocol failure occurs | Node supervision handles the failure. Delayed error delivery preserves its original classification. |
| A durable command may have been sent and its complete outcome is uncertain | The runtime protects admission and preserves the original intent in its pending state for reconciliation. Use the corresponding durable facts and pending API to determine the outcome. |

For read-only `EVAL` and `GET`, the independent socket write budget begins when the SDK sets the write deadline on the checked-out connection. The independent read budget begins after the SDK flushes the request and sets the read deadline. The timeout is a hint expiry when the original hint's deadline determined the socket cutoff. Normal socket budgets apply when maintenance notifications are disabled or unsupported. For Cluster auto-downgrade, the runtime uses normal budgets when the selected primary had already left maintenance notification mode before checkout and the socket peer matches. DNS evidence must be obtained within the original call window and agree with the slot route, peer IP and port.

## Recovery and observation

When a Fanout subscription fails, the node pauses new reads and keeps eligible old work under its current leases. A node-owned subscription can recover to a higher generation after the previous session exits and the runtime confirms the new acknowledgments and ACTIVE heartbeat. For a borrowed subscription, the host creates and opens the replacement and explicitly hands it to `RecoverSubscription`. A permanent stop or lost authority keeps admission closed.

- Use `Snapshot().Ready` for admission readiness, `Paused` for recovery, and `Inflight`, `Calling` and `ControlActive` for work and calls still in progress. Observe `Unsettled`, `HeartbeatPending` and `CleanupPending` before releasing resources or scheduling reconciliation.
- Inspect stable error categories and bounded `nalog` reasons such as `capacity`, `control_failed`, `unsettled`, `lua_key_policy` and `lua_key_probe`. Keep endpoint credentials, payloads and attempt tokens out of observability labels.
- For an uncertain action, retain its identity and consult the original durable record and the matching pending API, such as `AcceptPending` or `StartPending`. `CleanupMetadata` handles the old node's metadata under its cleanup conditions. Task and heartbeat reconciliation retain their own responsibility.
- The host owns external effects, process lifecycle and shared definitions. Keep an explicit coordinator for Go's Fanout cancellation cleanup and reentry. Shared Rust and Java wire names, keys and layout fields form a protocol baseline. Validate each operation before sharing a source across implementations, especially the Go-specific `CLEANING` and `CLEANED` phases.

[Full Chinese API and protocol reference](README.md) · [English architecture](../../docs/architecture.en.md#redisjob-runtime) · [Integration and upgrades](../../docs/migration.en.md#redisjob-layout-and-ownership)
