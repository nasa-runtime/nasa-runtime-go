package partition

import (
	"strings"

	"github.com/redis/go-redis/v9"

	"nasa/nadis"
)

// config.go —— PartitionCfg / KeyLayout / 路由（对照 Rust config.rs + mod.rs 的相关部分）。

// CompatibilityProfile 兼容 profile（对照 Rust CompatibilityProfile）。
//   - ProfileJavaV1：与 Java 节点混跑，无 V2 fence，仅 holds 双检查 + 裸 XACK，墙钟心跳；
//   - ProfileRustV2：带 V2 FencingStamp（acquire/ACK Lua 校验任期 counter），Redis TIME 心跳。
type CompatibilityProfile int

const (
	// ProfileJavaV1 与 Java 节点互通（无 V2 fence）。
	ProfileJavaV1 CompatibilityProfile = iota
	// ProfileRustV2 强 fencing（V2 stamp）。
	ProfileRustV2
)

// PoisonPolicy 毒消息处置策略（对照 Rust PoisonPolicy）。默认 Park（fail-closed）。
type PoisonPolicy int

const (
	// PoisonPark 转存 quarantine + 冻结分区，等管理 resume/drop（默认）。
	PoisonPark PoisonPolicy = iota
	// PoisonDrop fenced ACK 清出 PEL，丢弃。
	PoisonDrop
	// PoisonDlq park 转存 + 发布到 {prefix}:dlq。
	PoisonDlq
)

// GroupCfg 单个隔离组的配置（对照 Rust GroupCfg）。
type GroupCfg struct {
	// Count 本组分区数（0 = 沿用父级 PartitionCfg.Count）。
	Count uint32
	// Topics 路由到本组的 topic 列表（空 = 用逻辑名本身作唯一 topic）。
	Topics []string
	// MaxRedeliver 本组毒消息重投上限（0 = 沿用父级）。
	MaxRedeliver uint32
	// PoisonPolicy 本组毒消息策略（nil = 沿用父级）。
	PoisonPolicy *PoisonPolicy
}

// PartitionCfg 分区消费配置（对照 Rust PartitionCfg + StreamCfg 的合并）。
type PartitionCfg struct {
	// Enabled 总开关（对齐 Java partition.enabled）。false 时 Prepare fail-fast。
	Enabled bool
	// Namespace fencing bootstrap marker 的命名空间（namespace 级全局 marker）。
	Namespace string
	// DefaultGroup 默认组 stream 前缀（同时是 consumer group 名）。不得为空 / 不得含 `{`/`}`/`:`。
	DefaultGroup string
	// Count 默认组分区数（必须 > 0）。
	Count uint32
	// LockPrefix 分布式锁前缀（最终 Redis key = LockPrefix + "{prefix}:lock:{p}"）。
	LockPrefix string
	// Groups 隔离组（逻辑名 → 配置）。高频/低频隔离消费。
	Groups map[string]GroupCfg

	// ── 运行参数（对照 Rust StreamCfg + PartitionCfg）──
	// BatchSize XREADGROUP COUNT（默认 100）。
	BatchSize int
	// PollTimeoutMs 空轮冷流再 poll 间隔（NOBLOCK 语义，非 BLOCK 参数；默认 200）。
	PollTimeoutMs uint64
	// InflightMax 全局批次预算（背压深度；默认 = Count）。
	InflightMax int
	// RebalanceMs 再平衡/心跳周期（默认 10000）。
	RebalanceMs uint64
	// MinIdleMs orphan sweep 的 min-idle 阈值（默认 30000）。
	MinIdleMs uint64
	// DrainTimeoutMs 每次停机等待的上限（默认 5000）；超时后继续排干，可再次 Shutdown 等待。
	DrainTimeoutMs uint64
	// HandlerTimeoutMs 单桶 handler 协作期限（默认 30000）；到期取消 context，真实退出后才释放额度。
	HandlerTimeoutMs uint64
	// MaxRedeliver 毒消息重投上限（默认 5）。
	MaxRedeliver uint32
	// Poison 毒消息策略（默认 PoisonPark）。
	Poison PoisonPolicy
	// Profile 兼容 profile（默认 ProfileRustV2）。
	Profile CompatibilityProfile

	// ── stream auto-trim（对照 Rust StreamCfg.auto_trim_rate_ms / data_expire_ms）──
	// AutoTrimRateMs leader 周期 XTRIM 间隔（0 = 禁用 auto-trim；默认 60000）。
	AutoTrimRateMs uint64
	// DataExpireMs stream entry 保留时间窗（XTRIM MINID 的时间边界 = now-DataExpireMs；默认 3600000=1h）。
	DataExpireMs uint64
}

// withDefaults 填充零值默认（对照 Rust 各 cfg 的 Default + resolve）。
func (c PartitionCfg) withDefaults() PartitionCfg {
	if c.BatchSize <= 0 {
		c.BatchSize = 100
	}
	if c.PollTimeoutMs == 0 {
		c.PollTimeoutMs = 200
	}
	if c.InflightMax <= 0 {
		c.InflightMax = int(c.Count)
		if c.InflightMax <= 0 {
			c.InflightMax = 1
		}
	}
	if c.RebalanceMs == 0 {
		c.RebalanceMs = 10_000
	}
	if c.MinIdleMs == 0 {
		c.MinIdleMs = 30_000
	}
	if c.DrainTimeoutMs == 0 {
		c.DrainTimeoutMs = 5_000
	}
	if c.HandlerTimeoutMs == 0 {
		c.HandlerTimeoutMs = 30_000
	}
	if c.MaxRedeliver == 0 {
		c.MaxRedeliver = 5
	}
	// auto-trim 默认 60s 节奏 / 1h 保留窗（对照 Rust StreamCfg 默认）。
	// 注意：AutoTrimRateMs==0 是「显式禁用」语义，不在此填默认（与 RebalanceMs 等不同）。
	if c.DataExpireMs == 0 {
		c.DataExpireMs = 3_600_000
	}
	if c.LockPrefix == "" {
		c.LockPrefix = "DISTRIBUTED-LOCK:"
	}
	if c.Namespace == "" {
		c.Namespace = c.DefaultGroup
	}
	return c
}

// resolveGroup 把组级覆盖合并到父级 resolved 配置（对照 Rust resolved_partition/resolved_stream）。
// 默认组传 nil gcfg；隔离组传其 GroupCfg。返回该组的 resolved PartitionCfg + 分区数。
func (c PartitionCfg) resolveGroup(gcfg *GroupCfg) (PartitionCfg, uint32) {
	rc := c
	rc.Groups = nil // 子组运行时不再读 groups
	count := c.Count
	if gcfg != nil {
		if gcfg.Count > 0 {
			count = gcfg.Count
		}
		if gcfg.MaxRedeliver > 0 {
			rc.MaxRedeliver = gcfg.MaxRedeliver
		}
		if gcfg.PoisonPolicy != nil {
			rc.Poison = *gcfg.PoisonPolicy
		}
	}
	rc.Count = count
	if rc.InflightMax <= 0 {
		rc.InflightMax = int(count)
	}
	return rc, count
}

// KeyLayout 分区组的 key 布局——字段即协议（对照 Rust KeyLayout）。
type KeyLayout struct {
	// Prefix stream 前缀，同时是 consumer group 名。cluster 下为 `{base}` hash-tag。
	Prefix string
	// Profile 本节点 profile（仅 nodes ZSET key 按 profile 隔离，见 Nodes）。
	Profile CompatibilityProfile
}

// Stream 分区 stream：`{prefix}:{p}`（不含 profile：跨 profile 单 owner 信任根）。
func (l KeyLayout) Stream(p uint32) string {
	return l.Prefix + ":" + itoa(uint64(p))
}

// LockBusinessKey 分区锁的业务 key：`{prefix}:lock:{p}`（传给锁层后再叠 LockPrefix）。
func (l KeyLayout) LockBusinessKey(p uint32) string {
	return l.Prefix + ":lock:" + itoa(uint64(p))
}

// Nodes 活节点 ZSET：RustV2=`{prefix}:nodes:v2`（Redis TIME 时基，独立心跳域）；
// JavaV1=`{prefix}:nodes`（墙钟时基，与 Java 节点互通）。跨时基物理隔离防误驱逐。
func (l KeyLayout) Nodes() string {
	if l.Profile == ProfileRustV2 {
		return l.Prefix + ":nodes:v2"
	}
	return l.Prefix + ":nodes"
}

// Wake 再平衡唤醒 Pub/Sub 通道：`{prefix}:wake`。
func (l KeyLayout) Wake() string { return l.Prefix + ":wake" }

// Group consumer group 名 = prefix（组名与 stream 前缀同名，全节点共用）。
func (l KeyLayout) Group() string { return l.Prefix }

// lockFullKey 分区锁完整 Redis key（= LockPrefix + 业务 key；fenced Lua 的 hexists 用）。
func lockFullKey(lockPrefix string, l KeyLayout, p uint32) string {
	return lockPrefix + l.LockBusinessKey(p)
}

// buildGroupLayout 为一个组（默认/隔离）构造 KeyLayout：cluster 下包成 `{base}` hash-tag，
// 使本组全部 key 同 slot（避多键 Lua CROSSSLOT）；单机 prefix 不变（对照 Rust build_group_layout）。
func buildGroupLayout(client redis.UniversalClient, base string, profile CompatibilityProfile) KeyLayout {
	prefix := base
	if isCluster(client) {
		prefix = "{" + base + "}"
	}
	return KeyLayout{Prefix: prefix, Profile: profile}
}

// isCluster 判断底层是否集群 client（cluster 下才需 hash-tag relayout）。
func isCluster(client redis.UniversalClient) bool {
	_, ok := client.(*redis.ClusterClient)
	return ok
}

// itoa 无 fmt 的 uint64 十进制（热路径 key 拼接用）。
func itoa(v uint64) string {
	if v == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}

// ─────────────────────────────────────────────────────────────────────────
// Java 兼容哈希路由（KeyLayoutV1；混跑/读 Java 数据的前提，对照 Rust mod.rs §一）
// ─────────────────────────────────────────────────────────────────────────

// javaStringHash 逐位复刻 Java String.hashCode()：按 UTF-16 code unit 计算，
// h = s[0]*31^(n-1)+...+s[n-1]，wrapping 对齐 Java int 溢出。权威向量："abc" → 96354。
func javaStringHash(s string) int32 {
	var h int32
	for _, r := range []rune(s) {
		// 逐 UTF-16 code unit：BMP 内单 unit，补充平面拆成高/低代理对（与 Java 一致）。
		if r > 0xFFFF {
			r -= 0x10000
			hi := int32(0xD800 + (r >> 10))
			lo := int32(0xDC00 + (r & 0x3FF))
			h = h*31 + hi
			h = h*31 + lo
		} else {
			h = h*31 + int32(r)
		}
	}
	return h
}

// javaLongHash 逐位复刻 Java Long.hashCode()：(int)(v ^ (v >>> 32))（>>> 无符号右移）。
func javaLongHash(v int64) int32 {
	return int32(v ^ int64(uint64(v)>>32))
}

// routeStr 路由：(hash & Integer.MAX_VALUE) % count（屏蔽符号位；对照 Rust route_str）。
func routeStr(key string, count uint32) uint32 {
	if count == 0 {
		return 0
	}
	return uint32(javaStringHash(key)&0x7FFF_FFFF) % count
}

// routeI64 i64 路由 key（uid/orderId 等数字标识，免 to_string）。
func routeI64(key int64, count uint32) uint32 {
	if count == 0 {
		return 0
	}
	return uint32(javaLongHash(key)&0x7FFF_FFFF) % count
}

// validateGroupName 校验隔离组逻辑名（对照 Rust prepare 的校验）。
func validateGroupName(logical string) error {
	if strings.TrimSpace(logical) == "" || strings.ContainsAny(logical, "{}") {
		return errConfig("partition.groups 逻辑名(%q)非法：不能为空且不得含 `{`/`}`", logical)
	}
	return nil
}

// validateDefaultGroup 校验默认组名（cluster 下作 hash-tag，不得含 `{`/`}`/`:`）。
func validateDefaultGroup(g string) error {
	if g == "" || strings.ContainsAny(g, "{}:") {
		return errConfig("partition.default_group(%q)非法：不能为空且不得含 `{`/`}`/`:`", g)
	}
	return nil
}

// 确保 nedis 包被引用（路由/keytag 复用父包导出符号；本文件其余地方按需引用）。
var _ = nadis.RedisSlot
