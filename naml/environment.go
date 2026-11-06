package naml

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"unicode/utf8"

	"nasa/nalog"
)

const MaxEnvironmentEntries = 4096
const MaxEnvironmentBytes = 2 << 20

// EnvVar 是调用方显式提供的原样环境名称和值，值不会被当作表达式再次执行。
type EnvVar struct {
	Name  string
	Value string
}

// Environment 是不可变且有界的环境快照，所有查询均不回到当前进程环境。
type Environment struct {
	values         map[string]string
	allowed        map[string]struct{}
	overlayAllowed map[string]struct{}
	bytes          int
}

// NewEnvironment 业务作用：冻结调用方提供的环境，不接受重复名称或无界材料。
// 参数说明：
// - entries：原样名称和值；空值仍是命中，非法 UTF-8 值只在实际查询时报告。
// 返回：完整快照；名称编码、重复、4096项或2MiB总字节限制失败不返回部分结果。
func NewEnvironment(entries ...EnvVar) (result *Environment, err error) {
	defer func() {
		observeEnvironment(0, err)
	}()
	return freezeEnvironment(entries)
}

// freezeEnvironment 业务作用：由显式输入和进程捕获共享纯快照校验，避免重复记录同一次装配。
// 参数说明：
// - entries：调用方提供或刚捕获的原样环境条目。
// 返回：独立且有界的快照；失败不返回部分值。
func freezeEnvironment(entries []EnvVar) (*Environment, error) {
	if len(entries) > MaxEnvironmentEntries {
		return nil, &ConfigError{kind: Limit}
	}
	result := &Environment{values: make(map[string]string, len(entries))}
	for _, entry := range entries {
		if !utf8.ValidString(entry.Name) {
			return nil, &ConfigError{kind: Encoding}
		}
		if _, exists := result.values[entry.Name]; exists {
			return nil, &ConfigError{kind: Duplicate}
		}
		if len(entry.Name) > MaxEnvironmentBytes-result.bytes {
			return nil, &ConfigError{kind: Limit}
		}
		result.bytes += len(entry.Name)
		if len(entry.Value) > MaxEnvironmentBytes-result.bytes {
			return nil, &ConfigError{kind: Limit}
		}
		result.bytes += len(entry.Value)
		result.values[strings.Clone(entry.Name)] = strings.Clone(entry.Value)
	}
	return result, nil
}

// CaptureEnvironment 业务作用：在应用授权的启动点捕获一次进程环境，后续重读不重新查询进程。
// 参数说明: 无。
// 返回：有界快照；非法名称在计入总预算后忽略，非法值留待实际查询时拒绝，不输出任何材料。
func CaptureEnvironment() (result *Environment, err error) {
	defer func() {
		observeEnvironment(1, err)
	}()
	entries := os.Environ()
	if len(entries) > MaxEnvironmentEntries {
		return nil, &ConfigError{kind: Limit}
	}
	variables := make([]EnvVar, 0, len(entries))
	bytes := 0
	for _, entry := range entries {
		name, value, found := strings.Cut(entry, "=")
		if !found {
			return nil, &ConfigError{kind: Encoding}
		}
		if len(name)+len(value) > MaxEnvironmentBytes-bytes {
			return nil, &ConfigError{kind: Limit}
		}
		bytes += len(name) + len(value)
		if utf8.ValidString(name) {
			variables = append(variables, EnvVar{
				Name:  name,
				Value: value,
			})
		}
	}
	return freezeEnvironment(variables)
}

// RestrictFallback 业务作用：冻结占位符允许查询的确切环境名称，缺失也不能绕过权限拒绝。
// 参数说明：
// - names：原样名称白名单，空集合禁止所有环境查询；不自动允许其规范化形式。
// 返回：共享不可变值的新快照；原快照不变，名称重复、编码或预算错误拒绝。
func (e *Environment) RestrictFallback(names ...string) (snapshot *Environment, err error) {
	defer func() {
		observeEnvironment(2, err)
	}()
	return e.restrict(names, false)
}

// NarrowFallback 业务作用：向下游交付不超过原查询权限的环境快照，不读取或验证尚未使用的值。
// 参数说明：
// - names：下游要求的确切名称，最多4096项且合计2MiB；空集合禁止全部查询，重复或非法编码拒绝。
// 返回：共享不可变值、保留覆盖权限的新快照；原回退白名单存在时，任何超出原名单的名称都返回Denied，不扩大原权限。
func (e *Environment) NarrowFallback(names ...string) (snapshot *Environment, err error) {
	defer func() {
		observeEnvironment(2, err)
	}()
	result, err := e.restrict(names, false)
	if err != nil {
		return nil, err
	}
	if e != nil && e.allowed != nil {
		for name := range result.allowed {
			// 只复核名字权限，不通过Lookup读取值；未启用或尚未使用的凭据不能因冻结下游权限而被提前访问。
			if _, allowed := e.allowed[name]; !allowed {
				return nil, &ConfigError{kind: Denied}
			}
		}
	}
	return result, nil
}

// RestrictOverlay 业务作用：限制可以参与结构覆盖的确切环境名称，不改变占位符回退权限。
// 参数说明：
// - names：结构覆盖白名单；空名单跳过所有环境覆盖项，不把未授权项作为缺失错误。
// 返回：共享不可变值的新快照；名称、重复和容量校验失败不返回部分权限。
func (e *Environment) RestrictOverlay(names ...string) (snapshot *Environment, err error) {
	defer func() {
		observeEnvironment(4, err)
	}()
	return e.restrict(names, true)
}

// restrict 业务作用：为两种独立环境权限建立有界名单，保留另一种权限及原始快照。
// 参数说明：
// - names：需要冻结的确切环境名称。
// - overlay：true 限制结构覆盖，false 限制占位符回退。
// 返回：新的不可变快照；拒绝重复、非法编码或超额名单。
func (e *Environment) restrict(names []string, overlay bool) (*Environment, error) {
	if len(names) > MaxEnvironmentEntries {
		return nil, &ConfigError{kind: Limit}
	}
	result := &Environment{}
	if e != nil {
		result.values, result.bytes = e.values, e.bytes
		result.allowed, result.overlayAllowed = e.allowed, e.overlayAllowed
	}
	allowed := make(map[string]struct{}, len(names))
	bytes := 0
	for _, name := range names {
		if !utf8.ValidString(name) {
			return nil, &ConfigError{kind: Encoding}
		}
		if _, exists := allowed[name]; exists {
			return nil, &ConfigError{kind: Duplicate}
		}
		if len(name) > MaxEnvironmentBytes-bytes {
			return nil, &ConfigError{kind: Limit}
		}
		bytes += len(name)
		allowed[strings.Clone(name)] = struct{}{}
	}
	if overlay {
		result.overlayAllowed = allowed
	} else {
		result.allowed = allowed
	}
	return result, nil
}

// Lookup 业务作用：在固定权限内查询原样环境值，不执行原值中的表达式。
// 参数说明：
// - name：当前查询的确切名称。
// 返回：原值和是否存在；未授权先返回 Denied，非法值编码返回 Encoding，nil 快照为空环境。
func (e *Environment) Lookup(name string) (value string, found bool, err error) {
	defer func() {
		observeEnvironment(3, err)
	}()
	return e.lookup(name)
}

// lookup 业务作用：让完整候选求值统一承担失败观测，内部查询不重复输出或执行表达式。
// 参数说明：
// - name：当前确切环境名称。
// 返回：权限允许的原样值；权限拒绝优先于缺失或无效值。
func (e *Environment) lookup(name string) (string, bool, error) {
	if e == nil {
		return "", false, nil
	}
	if e.allowed != nil {
		// 未获授权的名称即使不存在，也不能经默认值绕过权限裁决。
		if _, allowed := e.allowed[name]; !allowed {
			return "", false, &ConfigError{kind: Denied}
		}
	}
	value, found := e.values[name]
	if found && !utf8.ValidString(value) {
		return "", false, &ConfigError{kind: Encoding}
	}
	return value, found, nil
}

// String 业务作用：防止环境快照在普通格式化时暴露名称或值。
// 参数说明: 无。
// 返回：仅包含条目和字节规模的描述。
func (e Environment) String() string {
	return fmt.Sprintf("naml.Environment{entries:%d,bytes:%d}", len(e.values), e.bytes)
}

// GoString 业务作用：让详细格式化遵循同一环境材料保护边界。
// 参数说明: 无。
// 返回：仅规模描述。
func (e Environment) GoString() string {
	return e.String()
}

// LogValue 业务作用：让结构化日志只编码环境规模。
// 参数说明: 无。
// 返回：不含名称和值的固定字段组。
func (e Environment) LogValue() slog.Value {
	return slog.GroupValue(slog.Int("entries", len(e.values)), slog.Int("bytes", e.bytes))
}

var environmentFaults [5]nalog.EventGate

// observeEnvironment 业务作用：为环境创建、权限声明和直接查询提供固定来源事件，不按名称扩张状态。
// 参数说明：
// - operation：创建、捕获、两类权限或直接查询的固定索引。
// - err：当前完整操作结果。
// 返回：失败有限输出，后续有效操作观察恢复；不输出环境名称、值或底层正文。
func observeEnvironment(operation int, err error) {
	name := [...]string{"environment_prepare", "environment_capture", "environment_restrict", "environment_lookup", "environment_overlay_restrict"}[operation]
	gate := &environmentFaults[operation]
	if err != nil {
		kind := Invalid
		var configured *ConfigError
		if errors.As(err, &configured) {
			kind = configured.kind
		}
		level := slog.LevelError
		if kind == Limit {
			level = slog.LevelWarn
		}
		if decision := gate.Failure(); decision.Emit {
			configLogger.Log(context.Background(), level, "configuration environment rejected", "operation", name, "reason", string(kind), "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	if decision := gate.Recovery(); decision.Emit {
		configLogger.Info("configuration environment observed valid", "operation", name, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	if operation != 3 {
		configLogger.Info("configuration environment prepared", "operation", name)
	}
}
