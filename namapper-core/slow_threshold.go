package namapper_core

import (
	"errors"
	"time"
)

const DefaultMapperSlowMilliseconds uint64 = 1000
const MaxMapperSlowMilliseconds uint64 = 300000

var ErrMapperSlowPolicyInvalid = errors.New("namapper-core: invalid slow execution thresholds")

type MapperSlowMethodThreshold struct {
	Method       string
	Milliseconds uint64
}

type MapperSlowThresholdConfig struct {
	DefaultMilliseconds uint64
	Methods             []MapperSlowMethodThreshold
}

// MapperSlowThresholds只绑定原静态目录，不允许按请求更改阈值或复用同名新目录的身份。
type MapperSlowThresholds struct {
	state *mapperSlowThresholdState
}

type mapperSlowThresholdState struct {
	catalog *mapperMethodCatalogState
	values  []uint64
}

// DefaultMapperSlowThresholdConfig 业务作用：为静态方法目录提供统一慢执行判定基线，不隐式启用SQL或参数日志。
// 参数说明: 无。
// 返回：默认1000毫秒且无方法覆盖的独立配置值。
func DefaultMapperSlowThresholdConfig() MapperSlowThresholdConfig {
	return MapperSlowThresholdConfig{DefaultMilliseconds: DefaultMapperSlowMilliseconds}
}

// NewMapperSlowThresholds 业务作用：在执行前冻结默认阈值和精确方法覆盖，使同一方法的慢计数不随请求改变。
// 参数说明：
// - catalog：原静态方法目录，空目录合法。
// - config：默认及覆盖阈值均须为1至300000毫秒；覆盖方法须已声明且不得重复。
// 返回：原目录专属的不可变阈值；无效、超量、重复或未知方法整体拒绝，不创建动态方法或访问数据库。
func NewMapperSlowThresholds(catalog *MapperMethodCatalog, config MapperSlowThresholdConfig) (*MapperSlowThresholds, error) {
	if catalog == nil || catalog.state == nil || config.DefaultMilliseconds < 1 || config.DefaultMilliseconds > MaxMapperSlowMilliseconds || len(config.Methods) > len(catalog.state.methods) {
		return nil, ErrMapperSlowPolicyInvalid
	}
	values := make([]uint64, len(catalog.state.methods))
	for i := range values {
		values[i] = config.DefaultMilliseconds
	}
	seen := make([]bool, len(values))
	for _, override := range config.Methods {
		if override.Milliseconds < 1 || override.Milliseconds > MaxMapperSlowMilliseconds {
			return nil, ErrMapperSlowPolicyInvalid
		}
		method, err := catalog.Lookup(override.Method)
		if err != nil || seen[method.index] {
			// 未声明或重复覆盖没有唯一生效证据，不能选择部分候选后继续开放执行。
			return nil, ErrMapperSlowPolicyInvalid
		}
		seen[method.index] = true
		values[method.index] = override.Milliseconds
	}
	return &MapperSlowThresholds{state: &mapperSlowThresholdState{
		catalog: catalog.state,
		values:  values,
	}}, nil
}

// Milliseconds 业务作用：按原方法身份读取冻结阈值，不根据名称或数字槽位重新选择目录。
// 参数说明：
// - method：必须属于本阈值集合绑定的原目录。
// 返回：正且有界的毫秒阈值；空集合、外部目录或无效方法拒绝。
func (p *MapperSlowThresholds) Milliseconds(method MapperMethod) (uint64, error) {
	if p == nil || p.state == nil || method.catalog != p.state.catalog || method.index < 0 || method.index >= len(p.state.values) {
		return 0, ErrMapperSlowPolicyInvalid
	}
	return p.state.values[method.index], nil
}

// Values 业务作用：为独立执行适配器完整冻结原目录阈值，避免只校验非空方法而遗漏空目录的身份约束。
// 参数说明：
// - catalog：必须是本策略原静态目录，句柄副本合法，同名新目录不接受。
// 返回：按原目录槽顺序的独立毫秒列表，空目录合法；nil或零策略、目录身份或长度不符整体拒绝，不回退默认值。
func (p *MapperSlowThresholds) Values(catalog *MapperMethodCatalog) ([]uint64, error) {
	if p == nil || p.state == nil {
		return nil, ErrMapperSlowPolicyInvalid
	}
	return mapperSlowValues(catalog, p)
}

// IsSlow 业务作用：以原始时长统一判定是否达到冻结阈值，不截断为整数毫秒。
// 参数说明：
// - method：原目录的方法身份。
// - duration：实际客户端执行的非负时长，流调用方须排除消费者处理时间。
// 返回：达到或超过阈值时true；负时长或身份无效时拒绝，不执行日志或改变阈值。
func (p *MapperSlowThresholds) IsSlow(method MapperMethod, duration time.Duration) (bool, error) {
	threshold, err := p.Milliseconds(method)
	if err != nil || duration < 0 {
		return false, ErrMapperSlowPolicyInvalid
	}
	return duration >= time.Duration(threshold)*time.Millisecond, nil
}

// mapperSlowValues 业务作用：为独立观察域复制原目录阈值，公开配置句柄置零不能改变已经生效的规则。
// 参数说明：
// - catalog：观察域绑定的原目录。
// - thresholds：可选冻结集合，nil使用1000毫秒默认；非nil零值或其它目录不能回退默认。
// 返回：与原目录同长的独立正阈值列表；身份不符拒绝，不按同名新目录重绑。
func mapperSlowValues(catalog *MapperMethodCatalog, thresholds *MapperSlowThresholds) ([]uint64, error) {
	if catalog == nil || catalog.state == nil {
		return nil, ErrMapperSlowPolicyInvalid
	}
	if thresholds == nil {
		values := make([]uint64, len(catalog.state.methods))
		for i := range values {
			values[i] = DefaultMapperSlowMilliseconds
		}
		return values, nil
	}
	if thresholds.state == nil || thresholds.state.catalog != catalog.state || len(thresholds.state.values) != len(catalog.state.methods) {
		return nil, ErrMapperSlowPolicyInvalid
	}
	return append([]uint64(nil), thresholds.state.values...), nil
}

// String 业务作用：阈值集合默认诊断不展开目录、方法或SQL材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (p MapperSlowThresholds) String() string {
	return "namapper_core.MapperSlowThresholds"
}

// GoString 业务作用：详细格式化同样保持静态阈值绑定私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (p MapperSlowThresholds) GoString() string {
	return p.String()
}
