package naoutbox_core

import (
	"context"
	"strings"
)

const (
	DefaultChannel   = "global"
	MaxChannelRoutes = 1024
)

// ChannelRoutes只持有有界不可变的aggregate type到lane映射；值副本共享原冻结内容，不安装全局策略。
type ChannelRoutes struct {
	state *channelRoutesState
}

type channelRoutesState struct {
	routes map[string]string
}

type ChannelRoutesSnapshot struct {
	Valid         bool
	Routes        int
	RetainedBytes int
}

// ValidChannelName 业务作用：限制lane名可安全进入持久列、共享锁名和显式观察域，不做任何改写。
// 参数说明：
// - channel：待用于持久路由的原通道名。
// 返回：1至64字节且仅含小写ASCII字母、数字、下划线、连字符和点时true，global为普通合法lane。
func ValidChannelName(channel string) bool {
	if len(channel) == 0 || len(channel) > 64 {
		return false
	}
	for i := range len(channel) {
		b := channel[i]
		if !(b >= 'a' && b <= 'z' || b >= '0' && b <= '9' || b == '_' || b == '-' || b == '.') {
			return false
		}
	}
	return true
}

// NewChannelRoutes 业务作用：在副作用前完整校验并冻结有限路由候选，供持久适配器安装时比较与复用。
// 参数说明：
// - ctx：候选准备与最终观察共用的原期限。
// - routes：最多1024条完整映射，聚合类型1至128字节UTF-8且无NUL；调用结束前不得并发修改。
// 返回：独立冻结内容，空映射合法且全部回退global；非法、超限或交付前取消不交付候选，不修改全局策略或持久事件。
func NewChannelRoutes(ctx context.Context, routes map[string]string) (*ChannelRoutes, error) {
	if ctx == nil || len(routes) > MaxChannelRoutes {
		observeChannelRoutes(false, false)
		return nil, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		observeChannelRoutes(false, true)
		return nil, err
	}
	// 先验证完整声明，再保留内容，避免错误后交付部分路由或留下任意大小的输入引用。
	for aggregateType, channel := range routes {
		if !validText(aggregateType, 128) || !ValidChannelName(channel) {
			observeChannelRoutes(false, false)
			return nil, ErrInvalid
		}
	}
	frozen := make(map[string]string, len(routes))
	for aggregateType, channel := range routes {
		frozen[strings.Clone(aggregateType)] = strings.Clone(channel)
	}
	if err := ctx.Err(); err != nil {
		observeChannelRoutes(false, true)
		return nil, err
	}
	policy := &ChannelRoutes{state: &channelRoutesState{routes: frozen}}
	observeChannelRoutes(true, false)
	outboxLogger.Info("outbox channel routes frozen", "operation", "channel_routes_create", "routes", len(frozen))
	// 观察也消耗原准备预算；候选尚未安装，不得在原期限结束后交付使用资格。
	if err := ctx.Err(); err != nil {
		observeChannelRoutes(false, true)
		return nil, err
	}
	return policy, nil
}

// Resolve 业务作用：按原聚合类型的精确字节选择冻结lane，不从事件正文、租户或aggregate ID推导分片。
// 参数说明：
// - aggregateType：已验证事件的聚合类型，仍在入口复验其文本边界。
// 返回：命中时返回原lane，否则global；无效对象或类型返回ErrInvalid，不隐式创建默认策略或改变路由。
func (r *ChannelRoutes) Resolve(aggregateType string) (string, error) {
	if r == nil || r.state == nil || !validText(aggregateType, 128) {
		return "", ErrInvalid
	}
	if channel, ok := r.state.routes[aggregateType]; ok {
		return channel, nil
	}
	return DefaultChannel, nil
}

// Equal 业务作用：比较两份完整有效路由候选，供适配器拒绝运行期换路由并接受同内容重放。
// 参数说明：
// - other：待比较的另一份冻结候选。
// 返回：两份有效映射逐项精确相同时true，输入顺序无影响；无效对象始终false，不输出配置材料。
func (r *ChannelRoutes) Equal(other *ChannelRoutes) bool {
	if r == nil || r.state == nil || other == nil || other.state == nil || len(r.state.routes) != len(other.state.routes) {
		return false
	}
	for aggregateType, channel := range r.state.routes {
		if actual, ok := other.state.routes[aggregateType]; !ok || actual != channel {
			return false
		}
	}
	return true
}

// Snapshot 业务作用：观察冻结候选的有效性和有限保留量，不泄露路由键或lane材料。
// 参数说明: 无。
// 返回：独立数量快照，RetainedBytes只计原UTF-8键和值，不表示Go堆上限。
func (r *ChannelRoutes) Snapshot() ChannelRoutesSnapshot {
	if r == nil || r.state == nil {
		return ChannelRoutesSnapshot{}
	}
	bytes := 0
	for aggregateType, channel := range r.state.routes {
		bytes += len(aggregateType) + len(channel)
	}
	return ChannelRoutesSnapshot{
		Valid:         true,
		Routes:        len(r.state.routes),
		RetainedBytes: bytes,
	}
}

// String 业务作用：避免普通格式化展开原聚合类型和lane声明。
// 参数说明: 无。
// 返回：固定类型摘要。
func (r ChannelRoutes) String() string {
	return "naoutbox_core.ChannelRoutes"
}

// GoString 业务作用：让详细格式化同样不暴露冻结配置材料。
// 参数说明: 无。
// 返回：固定安全摘要。
func (r ChannelRoutes) GoString() string {
	return r.String()
}
