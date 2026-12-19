package job

import (
	"errors"
	"log/slog"
	"strconv"
	"strings"
)

const (
	MaxNameBytes      = 128
	MaxNameInputBytes = 1024
	MaxLayoutCount    = 1<<31 - 1
)

var ErrName = errors.New("nadis/job: canonical name rejected")
var ErrKeyspace = errors.New("nadis/job: keyspace declaration rejected")

type KeyspaceConfig struct {
	Qualifier         string
	Namespace         string
	ShardCount        uint32
	FanoutBucketCount uint32
}

type Keyspace struct {
	state *keyspaceState
}

type keyspaceState struct {
	config KeyspaceConfig
	scope  string
}

type ShardKeys struct {
	Prefix     string
	Schedule   string
	Jobs       string
	Control    string
	Visible    string
	Leases     string
	Waiting    string
	Running    string
	Fences     string
	Completion string
	Reaping    string
}

type RegistryKeys struct {
	Prefix        string
	Layout        string
	RuntimeLayout string
	Executors     string
	GC            string
}

type FanoutKeys struct {
	Prefix     string
	Roots      string
	GC         string
	Receipts   string
	Ready      string
	Leases     string
	Completion string
}

// NormalizeName 业务作用：规范化普通名称的首尾ASCII空白，来源身份由来源登记与键布局单独约束。
// 参数说明：
// - value：最多MaxNameInputBytes的原名称，仅允许移除空格、tab、CR、LF、垂直tab和换页。
// 返回：独立的1至MaxNameBytes字节名称，首字节为ASCII字母或数字，其余另允许._:-；非法或超量返回ErrName。
func NormalizeName(value string) (string, error) {
	return normalizeName(value, " \t\r\n\v\f")
}

// normalizeQualifier 业务作用：统一登记与键布局的来源身份，防止非法名称归入已有来源。
// 参数说明：
// - value：未经裁剪的来源名，只允许在两端添加普通空格。
// 返回：合法时返回独立的规范名称，超长、空白、保留别名或非法字符返回ErrName。
func normalizeQualifier(value string) (string, error) {
	// 来源决定客户端和键前缀，不能像普通名称那样裁掉制表符或换行后再授权。
	name, err := normalizeName(value, " ")
	if err != nil {
		return "", err
	}
	// Java 将默认源和 Bean 后缀按大小写无关的别名解释，Rust 登记时保留 default。
	// 拒绝为别名派生独立键空间，也不能把已有键静默改绑到另一个来源。
	const suffix = "RedisProxy"
	if name == "default" || (name != "primary" && strings.EqualFold(name, "primary")) ||
		(len(name) >= len(suffix) && strings.EqualFold(name[len(name)-len(suffix):], suffix)) {
		return "", ErrName
	}
	return name, nil
}

// normalizeName 业务作用：按字段允许的外围字符裁剪，在长度预算内冻结可用于路由的名称。
// 参数说明：
// - value：调用方提供的原始名称。
// - cutset：该字段允许在两端移除的字符集合。
// 返回：规范名称的独立副本，超长或含非法字符时返回ErrName。
func normalizeName(value, cutset string) (string, error) {
	if len(value) > MaxNameInputBytes {
		return "", ErrName
	}
	name := strings.Trim(value, cutset)
	if !canonicalName(name) {
		return "", ErrName
	}
	return strings.Clone(name), nil
}

// NewKeyspace 业务作用：冻结RedisJob的原source、命名空间及持久布局，仅派生固定索引键而不创建Redis状态。
// 参数说明：
// - config：Qualifier只裁剪普通空格且禁止冒号，Namespace按普通名称规则规范化，两种数量须为1至MaxLayoutCount。
// 返回：不按数量预分配数组的不可变布局；任何字段非法整体拒绝，不读取布局marker或授予调度执行权。
func NewKeyspace(config KeyspaceConfig) (*Keyspace, error) {
	qualifier, err := normalizeQualifier(config.Qualifier)
	if err != nil {
		return nil, err
	}
	namespace, err := NormalizeName(config.Namespace)
	if err != nil {
		return nil, err
	}
	// 第一个冒号必须唯一分隔source与namespace，否则不同来源组合可能拼成相同scope并共享执行状态。
	if strings.Contains(qualifier, ":") {
		return nil, ErrKeyspace
	}
	if config.ShardCount == 0 || config.ShardCount > MaxLayoutCount || config.FanoutBucketCount == 0 || config.FanoutBucketCount > MaxLayoutCount {
		return nil, ErrKeyspace
	}
	config.Qualifier, config.Namespace = qualifier, namespace
	return &Keyspace{state: &keyspaceState{
		config: config,
		scope:  qualifier + ":" + namespace,
	}}, nil
}

// Config 业务作用：读取同一原布局的规范声明，供调用方核对部署身份及持久数量，不能改绑已创建布局。
// 参数说明: 无。
// 返回：独立配置值；空或零句柄拒绝，不查询Redis已有布局。
func (k *Keyspace) Config() (KeyspaceConfig, error) {
	state, err := k.layout()
	if err != nil {
		return KeyspaceConfig{}, err
	}
	return state.config, nil
}

// ScheduleShard 业务作用：按共享有符号FNV-1a及floorMod为已规范任务名选择持久调度分片。
// 参数说明：
// - jobName：已经规范的1至128字节ASCII任务名，不在路由时去空白或改变原身份。
// 返回：原ShardCount范围内的下标；非法句柄或名称拒绝，不登记任务或选择执行器。
func (k *Keyspace) ScheduleShard(jobName string) (uint32, error) {
	state, err := k.layout()
	if err != nil {
		return 0, err
	}
	if !canonicalName(jobName) {
		return 0, ErrName
	}
	return stablePartition(jobName, state.config.ShardCount), nil
}

// FanoutBucket 业务作用：按同一冻结批次标识选择Fanout原子边界，重发和目标变化不能改用另一桶。
// 参数说明：
// - fanoutID：已冻结的有界ASCII标识，仅核对名称字节，不据此证明批次已创建或拥有执行权。
// 返回：原FanoutBucketCount范围内的下标；非法句柄或非规范标识拒绝。
func (k *Keyspace) FanoutBucket(fanoutID string) (uint32, error) {
	state, err := k.layout()
	if err != nil {
		return 0, err
	}
	if !canonicalName(fanoutID) {
		return 0, ErrName
	}
	return stablePartition(fanoutID, state.config.FanoutBucketCount), nil
}

// Shard 业务作用：同次交付原调度分片的完整固定索引键，保证后续脚本无需从业务名称猜测同slot边界。
// 参数说明：
// - shard：已由原布局选定的分片下标，必须小于ShardCount。
// 返回：同一hash tag的独立键组；越界拒绝，不返回部分键或扩大布局。
func (k *Keyspace) Shard(shard uint32) (ShardKeys, error) {
	prefix, err := k.shardPrefix(shard)
	if err != nil {
		return ShardKeys{}, err
	}
	return ShardKeys{
		Prefix:     prefix,
		Schedule:   prefix + "schedule",
		Jobs:       prefix + "jobs",
		Control:    prefix + "control",
		Visible:    prefix + "visible",
		Leases:     prefix + "leases",
		Waiting:    prefix + "waiting",
		Running:    prefix + "running",
		Fences:     prefix + "fences",
		Completion: prefix + "completion",
		Reaping:    prefix + "reaping",
	}, nil
}

// Registry 业务作用：交付独立registry slot的固定索引、基础布局与运行参数marker，不依赖尚未确认的调度分片。
// 参数说明: 无。
// 返回：原source与namespace的键组；空句柄拒绝，不读写marker或建立注册权威。
func (k *Keyspace) Registry() (RegistryKeys, error) {
	prefix, err := k.registryPrefix()
	if err != nil {
		return RegistryKeys{}, err
	}
	return RegistryKeys{
		Prefix:        prefix,
		Layout:        prefix + "layout",
		RuntimeLayout: prefix + "layout-runtime",
		Executors:     prefix + "executors",
		GC:            prefix + "gc",
	}, nil
}

// Fanout 业务作用：同次交付原Fanout桶内共享索引键，保持接收、执行与完成记录使用相同原子边界。
// 参数说明：
// - bucket：原批次路由的桶下标，必须小于FanoutBucketCount。
// 返回：固定桶的完整键组；越界拒绝，不返回部分键、不证明回执或租约有效。
func (k *Keyspace) Fanout(bucket uint32) (FanoutKeys, error) {
	prefix, err := k.fanoutPrefix(bucket)
	if err != nil {
		return FanoutKeys{}, err
	}
	return FanoutKeys{
		Prefix:     prefix,
		Roots:      prefix + "roots",
		GC:         prefix + "gc",
		Receipts:   prefix + "receipts",
		Ready:      prefix + "ready",
		Leases:     prefix + "lease",
		Completion: prefix + "completion",
	}, nil
}

// shardPrefix 业务作用：让固定索引与动态记录共用原分片边界门禁，不能通过单个记录入口派生布局外控制域。
// 参数说明：
// - shard：原已选择的分片下标，须小于冻结ShardCount。
// 返回：同slot前缀；空来源证据或越界固定拒绝，不回退默认分片。
func (k *Keyspace) shardPrefix(shard uint32) (string, error) {
	state, err := k.layout()
	if err != nil {
		return "", err
	}
	// 只允许冻结布局内的分片，避免把合法键形状误路由到未声明的控制域。
	if shard >= state.config.ShardCount {
		return "", ErrKeyspace
	}
	return "rjob:{" + state.scope + ":" + layoutIndex(shard) + "}:", nil
}

// registryPrefix 业务作用：让注册、能力与基础布局记录共同保持原source的独立registry原子边界。
// 参数说明: 无。
// 返回：原不可变scope的registry前缀；空句柄不派生默认来源。
func (k *Keyspace) registryPrefix() (string, error) {
	state, err := k.layout()
	if err != nil {
		return "", err
	}
	return "rjob:{" + state.scope + ":registry}:", nil
}

// fanoutPrefix 业务作用：共同限制批次索引、记录与频道在原桶范围内，不能格式化出未声明的hash tag继续迁移状态。
// 参数说明：
// - bucket：原选定桶下标，须小于冻结FanoutBucketCount。
// 返回：固定桶前缀；空句柄或越界拒绝，不改变批次路由。
func (k *Keyspace) fanoutPrefix(bucket uint32) (string, error) {
	state, err := k.layout()
	if err != nil {
		return "", err
	}
	// 桶数是持久布局，记录和订阅入口都不能绕过相同的范围限制。
	if bucket >= state.config.FanoutBucketCount {
		return "", ErrKeyspace
	}
	return "rjob:{" + state.scope + ":fanout:" + layoutIndex(bucket) + "}:", nil
}

// layout 业务作用：拒绝无原配置证据的句柄，避免零值悄然派生空namespace或默认来源键。
// 参数说明: 无。
// 返回：原不可变声明；空或已重赋为零的句柄固定拒绝。
func (k *Keyspace) layout() (*keyspaceState, error) {
	if k == nil || k.state == nil {
		return nil, ErrKeyspace
	}
	return k.state, nil
}

// canonicalName 业务作用：在路由边界只接受已经规范的ASCII名称，不改变参与哈希或拼键的原字节。
// 参数说明：
// - name：候选规范名称。
// 返回：长度及完整字符集合均合法才true，不去空白或创建副本。
func canonicalName(name string) bool {
	return canonicalNameWithin(name, MaxNameBytes)
}

// canonicalNameWithin 业务作用：保持同一ASCII字符合同，并为已组合的节点或执行器身份保留完整原字节上限。
// 参数说明：
// - name：候选规范名称或已冻结复合身份，不在此拆分或重新拼接。
// - maximum：本包固定的原名称或复合身份字节上限。
// 返回：完整长度与字符集合均合法才true，不截断、裁剪或创建副本。
func canonicalNameWithin(name string, maximum int) bool {
	if len(name) == 0 || len(name) > maximum {
		return false
	}
	for index := range len(name) {
		value := name[index]
		letterOrDigit := value >= 'a' && value <= 'z' || value >= 'A' && value <= 'Z' || value >= '0' && value <= '9'
		if !letterOrDigit && (index == 0 || value != '.' && value != '_' && value != ':' && value != '-') {
			return false
		}
	}
	return true
}

// stablePartition 业务作用：保留共享FNV-1a的32位回绕及有符号解释，避免高位哈希在不同语言落入不同分片。
// 参数说明：
// - value：已经受检的原ASCII身份字节。
// - count：原声明的正数量，不在此窄化为有符号除数。
// 返回：floorMod后的非负下标，不使用进程随机哈希。
func stablePartition(value string, count uint32) uint32 {
	hash := uint32(0x811c9dc5)
	for index := range len(value) {
		hash ^= uint32(value[index])
		hash *= 0x01000193
	}
	part := int64(int32(hash)) % int64(count)
	if part < 0 {
		part += int64(count)
	}
	return uint32(part)
}

// layoutIndex 业务作用：保持共享hash tag编号至少两位的十进制表示，不把补零宽度误作下标上限。
// 参数说明：
// - value：已经按原布局核对的非负下标。
// 返回：0至9前补一个零，其余保留完整十进制值。
func layoutIndex(value uint32) string {
	text := strconv.FormatUint(uint64(value), 10)
	if value < 10 {
		return "0" + text
	}
	return text
}

// String 业务作用：默认布局展示不展开source与namespace，避免隐式格式化泄露部署身份。
// 参数说明: 无。
// 返回：固定类型摘要，不读取原配置。
func (k Keyspace) String() string {
	return "job.Keyspace"
}

// GoString 业务作用：详细格式化同样保持原布局配置私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (k Keyspace) GoString() string {
	return k.String()
}

// LogValue 业务作用：结构日志不隐式展开持久键前缀或部署身份。
// 参数说明: 无。
// 返回：固定摘要，不执行Redis操作。
func (k Keyspace) LogValue() slog.Value {
	return slog.StringValue(k.String())
}
