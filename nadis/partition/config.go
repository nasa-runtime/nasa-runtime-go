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
	// BatchSize 每分区读取及历史恢复的记录上限（默认 100，最大 65536）。
	BatchSize int
	// PollTimeoutMs 空轮冷流再 poll 间隔（NOBLOCK 语义，非 BLOCK 参数；默认 200）。
	PollTimeoutMs uint64
	// InflightMax 本消费组正在读取或执行的批次额度（默认 = Count，最大 65536）。
	InflightMax int
	// SourceBudget 显式共享的源级责任容量；nil 时本 coordinator 使用独立默认预算。
	SourceBudget *SourceBudget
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
	// Profile 兼容 profile；零值为 ProfileJavaV1，强 fencing 须显式选择 ProfileRustV2。
	Profile CompatibilityProfile

	// ── stream auto-trim（对照 Rust StreamCfg.auto_trim_rate_ms / data_expire_ms）──
	// AutoTrimRateMs leader 周期 XTRIM 间隔（0 = 禁用 auto-trim；默认 60000）。
	AutoTrimRateMs uint64
	// DataExpireMs stream entry 保留时间窗（XTRIM MINID 的时间边界 = now-DataExpireMs；默认 3600000=1h）。
	DataExpireMs uint64
}

// withDefaults 业务作用：将可省略配置解析成运行时固定参数，不在运行中重新读取输入。
// 参数说明：无。
// 返回：解析后的配置副本；不验证容量，非法值由构造门禁拒绝。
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

// resolveGroup 业务作用：将组级覆盖合并为一个消费组的固定布局及运行参数。
// 参数说明：
// - gcfg：隔离组覆盖，nil 表示默认组。
// 返回：去除嵌套 Groups 后的配置与物理分区数；不创建跨组运行时。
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

// Stream 业务作用：确定不同 profile 共同竞争的物理分区 Stream。
// 参数说明：
// - p：物理分区号。
// 返回：组前缀与分区号组成的精确键，不包含 profile。
func (l KeyLayout) Stream(p uint32) string {
	return l.Prefix + ":" + itoa(uint64(p))
}

// LockBusinessKey 业务作用：为同一物理分区提供跨 profile 的单 owner 锁身份。
// 参数说明：
// - p：物理分区号。
// 返回：尚未叠加 LockPrefix 的业务锁键。
func (l KeyLayout) LockBusinessKey(p uint32) string {
	return l.Prefix + ":lock:" + itoa(uint64(p))
}

// Nodes 业务作用：隔离 Redis TIME 与墙钟两种成员心跳域，避免跨时基驱逐节点。
// 参数说明：无。
// 返回：RustV2 使用 nodes:v2 后缀，JavaV1 使用 nodes 后缀。
func (l KeyLayout) Nodes() string {
	if l.Profile == ProfileRustV2 {
		return l.Prefix + ":nodes:v2"
	}
	return l.Prefix + ":nodes"
}

// Wake 业务作用：定位消费组的再平衡唤醒通知通道。
// 参数说明：无。
// 返回：组前缀对应的 wake 通道，不提供持久消息责任。
func (l KeyLayout) Wake() string {
	return l.Prefix + ":wake"
}

// Group 业务作用：统一同组节点在 Redis 中使用的 consumer group 身份。
// 参数说明：无。
// 返回：与物理 Stream 前缀相同的组名。
func (l KeyLayout) Group() string {
	return l.Prefix
}

// lockFullKey 业务作用：绑定锁持有证明和 fenced Lua 到同一个物理锁键。
// 参数说明：
// - lockPrefix：来源冻结的锁前缀。
// - l：消费组布局。
// - p：物理分区号。
// 返回：包含锁前缀的完整 Redis key。
func lockFullKey(lockPrefix string, l KeyLayout, p uint32) string {
	return lockPrefix + l.LockBusinessKey(p)
}

// buildGroupLayout 业务作用：为 Cluster 的同组多键 Lua 固定共同 hash tag。
// 参数说明：
// - client：决定是否使用 Cluster 布局的来源。
// - base：已验证的组名。
// - profile：成员心跳兼容模式。
// 返回：Cluster 包装组名为 hash tag，其它来源保留原组名。
func buildGroupLayout(client redis.UniversalClient, base string, profile CompatibilityProfile) KeyLayout {
	prefix := base
	if isCluster(client) {
		prefix = "{" + base + "}"
	}
	return KeyLayout{
		Prefix:  prefix,
		Profile: profile,
	}
}

// isCluster 业务作用：根据实际客户端类型选择 Cluster 多键布局。
// 参数说明：
// - client：宿主注入的来源。
// 返回：实际类型为 ClusterClient 时为 true；包装者须保持该布局能力可见。
func isCluster(client redis.UniversalClient) bool {
	_, ok := client.(*redis.ClusterClient)
	return ok
}

// itoa 业务作用：为持久键和协议身份提供无前导零的无符号十进制表示。
// 参数说明：
// - v：待编码的协议数值。
// 返回：精确十进制字符串，不经过浮点转换。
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

// javaStringHash 业务作用：保持 UTF-16 字符串路由与已有 Java 物理分区一致。
// 参数说明：
// - s：业务路由键原文。
// 返回：按 UTF-16 code unit 和 int32 环绕语义计算的 String.hashCode 值。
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

// javaLongHash 业务作用：保持整数业务键与已有 Java 分区身份一致。
// 参数说明：
// - v：有符号 64 位业务身份。
// 返回：按无符号右移计算的 Long.hashCode 值。
func javaLongHash(v int64) int32 {
	return int32(v ^ int64(uint64(v)>>32))
}

// routeStr 业务作用：按共享字符串哈希定位固定物理分区。
// 参数说明：
// - key：业务路由键。
// - count：物理分区总数。
// 返回：合法分区号；零分区返回零，但构造门禁不允许该配置启动。
func routeStr(key string, count uint32) uint32 {
	if count == 0 {
		return 0
	}
	return uint32(javaStringHash(key)&0x7FFF_FFFF) % count
}

// routeI64 业务作用：按共享整数哈希定位固定物理分区，不经字符串编码改变路由。
// 参数说明：
// - key：整数业务身份。
// - count：物理分区总数。
// 返回：合法分区号；零分区返回零，实际构造必须拒绝零分区。
func routeI64(key int64, count uint32) uint32 {
	if count == 0 {
		return 0
	}
	return uint32(javaLongHash(key)&0x7FFF_FFFF) % count
}

// validateGroupName 业务作用：防止隔离组逻辑名破坏预定的 Cluster hash tag 布局。
// 参数说明：
// - logical：待验证的逻辑组名。
// 返回：非空且不含花括号时成功；否则返回配置错误。
func validateGroupName(logical string) error {
	if strings.TrimSpace(logical) == "" || strings.ContainsAny(logical, "{}") {
		return errConfig("partition.groups 逻辑名(%q)非法：不能为空且不得含 `{`/`}`", logical)
	}
	return nil
}

// validateDefaultGroup 业务作用：拒绝会混淆分区路径或 Cluster hash tag 的默认组名。
// 参数说明：
// - g：默认组的精确原文身份。
// 返回：非空且无花括号和冒号时成功，否则返回配置错误。
func validateDefaultGroup(g string) error {
	if g == "" || strings.ContainsAny(g, "{}:") {
		return errConfig("partition.default_group(%q)非法：不能为空且不得含 `{`/`}`/`:`", g)
	}
	return nil
}

// 确保 nedis 包被引用（路由/keytag 复用父包导出符号；本文件其余地方按需引用）。
var _ = nadis.RedisSlot
