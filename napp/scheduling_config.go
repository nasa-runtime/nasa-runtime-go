package napp

import (
	"context"
	"strings"
	"time"
)

const schedulingConfigPath = "scheduling"

// SchedulingPlan 固定当前启动代的本地或 Redis leader 调度配置。
type SchedulingPlan struct {
	declaration any
	exists      bool
	leader      bool
	key         string
	period      time.Duration
	redisSource string
	nodeID      string
}

// SchedulingPlan 业务作用：验证当前配置的调度模式和确切选主身份，保留启动声明供换代复验。
// 参数说明：
// - ctx：读取配置和最终交付的共同取消范围。
// 返回：校验后的固定计划，缺省为本地模式；非法类型、范围或未知字段拒绝。解析过程中不建立 Redis 连接。
func (s *ConfigSnapshot) SchedulingPlan(ctx context.Context) (*SchedulingPlan, error) {
	if ctx == nil || s == nil || s.resolution == nil || s.version == 0 {
		return nil, ErrSchedulingPlan
	}
	node, exists, err := s.Lookup(ctx, schedulingConfigPath)
	if err != nil {
		return nil, err
	}
	plan := &SchedulingPlan{
		declaration: node,
		exists:      exists,
		period:      time.Second,
		redisSource: "default",
	}
	if exists {
		fields, ok := node.(map[string]any)
		if !ok || !plan.parse(fields) {
			return nil, ErrSchedulingPlan
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return plan, nil
}

// parse 业务作用：固定来源、竞选键和周期，防止默认值误替换已明确声明的领导域。
// 参数说明：
// - fields：当前完整的 scheduling 配置对象。
// 返回：字段和条件约束都满足时为真；无法识别或越界的数据不交付应用。
func (p *SchedulingPlan) parse(fields map[string]any) bool {
	for field, value := range fields {
		var ok bool
		switch field {
		case "cluster":
			mode, valid := value.(string)
			ok = valid && (mode == "local" || mode == "leader")
			p.leader = mode == "leader"
		case "leader_key":
			if value == nil {
				continue
			}
			p.key, ok = value.(string)
		case "leader_period_ms":
			period, valid := configUnsigned(value)
			ok = valid && period >= 1 && period <= uint64((365*24*time.Hour)/time.Millisecond)
			if ok {
				p.period = time.Duration(period) * time.Millisecond
			}
		case "node_id":
			p.nodeID, ok = value.(string)
		case "redis_ref":
			p.redisSource, ok = value.(string)
			ok = ok && validSchedulingRedisRef(p.redisSource)
		}
		if !ok {
			return false
		}
	}
	return !p.leader || strings.TrimSpace(p.key) != ""
}

// validSchedulingRedisRef 业务作用：按照调度配置的确切来源语法识别已登记 Redis 身份。
// 参数说明：
// - name：配置提供的原资格名称。
// 返回：1 至 256 字节且只含 ASCII 字母、数字、点、下划线及连字符时为真。
func validSchedulingRedisRef(name string) bool {
	if len(name) == 0 || len(name) > 256 {
		return false
	}
	for _, value := range name {
		if !(value >= 'a' && value <= 'z' || value >= 'A' && value <= 'Z' ||
			value >= '0' && value <= '9' || value == '.' || value == '_' || value == '-') {
			return false
		}
	}
	return true
}
