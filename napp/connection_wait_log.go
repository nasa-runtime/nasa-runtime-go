package napp

import (
	"context"
	"errors"
	"log/slog"

	"nasa/nalog"
	"nasa/naml"
	"nasa/natx"
)

const MaxConnectionWaitPolicySources = 64
const ConnectionWaitLogConfigPath = "sql.observability"

var ErrConnectionWaitLogConfigInvalid = errors.New("napp: invalid connection wait log configuration or source directory")
var connectionWaitLogConfigFaults [5]nalog.EventGate

type ConnectionWaitLogPlan struct {
	state *connectionWaitLogPlanState
}

type connectionWaitLogPlanState struct {
	policies []natx.ConnectionWaitLogPolicy
}

type connectionWaitLogPatch struct {
	threshold *uint64
	enabled   *bool
	level     *slog.Level
	cooldown  *uint64
}

// ParseConnectionWaitLogPlan 业务作用：从同一原配置为显式原来源目录冻结等待政策，不按配置名称创建来源或授予取池权限。
// 参数说明：
// - ctx：读取、验证及交付前共用的原预算，不访问环境、数据库或秘密材料。
// - source：已求值Resolution，只投影取池及事务连接槽等待日志。
// - sources：最多64个原Source值，允许不同原来源同名但禁止重复同一原句柄，空目录合法。
// 返回：整份来源政策计划；任一声明、目录或取消失败不交付部分政策，不拥有来源生命周期或安装全局配置。
func ParseConnectionWaitLogPlan(ctx context.Context, source *naml.Resolution, sources []natx.Source) (*ConnectionWaitLogPlan, error) {
	if source == nil || source.Report().Nodes == 0 || len(sources) > MaxConnectionWaitPolicySources {
		observeConnectionWaitLogConfig(ctx, 0, false, ErrConnectionWaitLogConfigInvalid)
		return nil, ErrConnectionWaitLogConfigInvalid
	}
	frozen, directory := *source, append([]natx.Source(nil), sources...)
	return parseConnectionWaitLogPlan(ctx, &frozen, directory, 0)
}

// ConnectionWaitLogPlan 业务作用：为当前固定快照及原来源目录投影等待日志，避免新配置改写旧调用的窗口与权限。
// 参数说明：
// - ctx：本次投影的原预算及任务关联。
// - sources：实际承担连接责任的原Source值目录，最多64个，不从名称查找新来源。
// 返回：原快照及原来源绑定的完整计划；零值快照拒绝，取消或非法声明不交付部分值。
func (s *ConfigSnapshot) ConnectionWaitLogPlan(ctx context.Context, sources []natx.Source) (*ConnectionWaitLogPlan, error) {
	if s == nil || s.version == 0 || s.resolution == nil {
		observeConnectionWaitLogConfig(ctx, 0, false, ErrConfigSnapshotInvalid)
		return nil, ErrConfigSnapshotInvalid
	}
	if len(sources) > MaxConnectionWaitPolicySources {
		observeConnectionWaitLogConfig(ctx, s.version, false, ErrConnectionWaitLogConfigInvalid)
		return nil, ErrConnectionWaitLogConfigInvalid
	}
	frozen, directory, version := *s.resolution, append([]natx.Source(nil), sources...), s.version
	return parseConnectionWaitLogPlan(ctx, &frozen, directory, version)
}

// parseConnectionWaitLogPlan 业务作用：先确认完整原来源目录与全局至来源逐叶配置，再一次建立固定等待单元。
// 参数说明：
// - ctx：原取消与任务上下文。
// - source：宿主回调之前已经复制的Resolution。
// - sources：已经复制的原来源目录，来源句柄比较使用真实状态而非公开描述。
// - version：原快照版本，独立Resolution入口为零，仅作固定诊断。
// 返回：完整计划或原错误；其它观测政策仅验证父对象形状，不验证其叶子或宣称等待已实际装配。
func parseConnectionWaitLogPlan(ctx context.Context, source *naml.Resolution, sources []natx.Source, version uint64) (plan *ConnectionWaitLogPlan, err error) {
	defer func() {
		observeConnectionWaitLogConfig(ctx, version, plan != nil && err == nil, err)
	}()
	if ctx == nil {
		return nil, ErrConnectionWaitLogConfigInvalid
	}
	names := make(map[string]struct{}, len(sources))
	for index, source := range sources {
		identity := source.Identity()
		// 同一原句柄重复会为一份责任建立两套窗口；同名独立原来源仍各自持有真实权限。
		if identity.Generation == 0 {
			return nil, ErrConnectionWaitLogConfigInvalid
		}
		for _, previous := range sources[:index] {
			if source == previous {
				return nil, ErrConnectionWaitLogConfigInvalid
			}
		}
		names[identity.Name] = struct{}{}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// 读取层只接触固定错误外壳，配置分类不访问宿主原Error、Is或Unwrap。
	value, found, err := source.Lookup(metricsBorrowContext{Context: ctx}, "sql")
	if err != nil {
		return nil, restoreMetricsFailure(err)
	}
	settings := map[string]any{}
	if found {
		sql, err := connectionWaitLogObject(value, []string{"observability"})
		if err != nil {
			return nil, err
		}
		if value, exists := sql["observability"]; exists {
			settings, err = connectionWaitLogObject(value, []string{
				"console",
				"metrics",
				"slow_sql",
				"execution_error",
				"acquire_wait",
				"transaction_slot_wait",
				"alerts",
				"dispatcher",
				"datasource_overrides",
				"method_overrides",
			})
			if err != nil {
				return nil, err
			}
		}
	}
	global, err := connectionWaitLogChildren(settings)
	if err != nil {
		return nil, err
	}
	overrides := make(map[string][2]connectionWaitLogPatch)
	if value, found := settings["datasource_overrides"]; found {
		object := value.(map[string]any)
		if len(object) > len(names) {
			return nil, ErrConnectionWaitLogConfigInvalid
		}
		for name, value := range object {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			// 只有显式原目录已有名称才能参与继承，未知名称不能暗中预留来源或窗口。
			if _, known := names[name]; !known {
				return nil, ErrConnectionWaitLogConfigInvalid
			}
			object, err := connectionWaitLogObject(value, []string{
				"console",
				"slow_sql",
				"execution_error",
				"acquire_wait",
				"transaction_slot_wait",
				"alerts",
			})
			if err != nil {
				return nil, err
			}
			patches, err := connectionWaitLogChildren(object)
			if err != nil {
				return nil, err
			}
			overrides[name] = patches
		}
	}
	if value, found := settings["method_overrides"]; found {
		for _, value := range value.(map[string]any) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			// 等待属于原来源而非方法，方法层不能取得等待配置权限；其它方法叶子由对应入口解释。
			if _, err := connectionWaitLogObject(value, []string{
				"slow_sql",
				"execution_error",
				"alerts",
			}); err != nil {
				return nil, err
			}
		}
	}
	configs := make([][2]natx.ConnectionWaitLogConfig, len(sources))
	for index, source := range sources {
		for kind := range 2 {
			config := natx.DefaultConnectionWaitLogConfig()
			global[kind].apply(&config)
			overrides[source.Identity().Name][kind].apply(&config)
			configs[index][kind] = config
		}
	}
	state := &connectionWaitLogPlanState{policies: make([]natx.ConnectionWaitLogPolicy, len(sources))}
	for index := range sources {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		policy, err := natx.NewConnectionWaitLogPolicy(&sources[index], configs[index][0], configs[index][1])
		if err != nil {
			return nil, ErrConnectionWaitLogConfigInvalid
		}
		state.policies[index] = *policy
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &ConnectionWaitLogPlan{state: state}, nil
}

// connectionWaitLogObject 业务作用：保持等待政策父命名空间严格，已知其它能力只保留对象边界。
// 参数说明：
// - value：原配置的独立节点副本。
// - allowed：该层允许的固定子树名，不由配置动态扩张。
// 返回：原对象或固定错误；未知字段、null与非对象子树整体拒绝，不解释其它能力内部叶子。
func connectionWaitLogObject(value any, allowed []string) (map[string]any, error) {
	object, ok := value.(map[string]any)
	if !ok || len(object) > len(allowed) {
		return nil, ErrConnectionWaitLogConfigInvalid
	}
	for name, child := range object {
		known := false
		for _, candidate := range allowed {
			if candidate == name {
				known = true
				break
			}
		}
		if _, ok := child.(map[string]any); !known || !ok {
			return nil, ErrConnectionWaitLogConfigInvalid
		}
	}
	return object, nil
}

// connectionWaitLogChildren 业务作用：分别解析取池与事务连接槽的四叶patch，保持省略和显式值的区别。
// 参数说明：
// - parent：已经确认命名空间的原对象。
// 返回：两个经过完整类型及范围校验的patch；省略或空对象不重置上层值，任一非法叶子整体拒绝。
func connectionWaitLogChildren(parent map[string]any) ([2]connectionWaitLogPatch, error) {
	var patches [2]connectionWaitLogPatch
	for index, name := range []string{
		"acquire_wait",
		"transaction_slot_wait",
	} {
		value, found := parent[name]
		if !found {
			continue
		}
		object, ok := value.(map[string]any)
		if !ok || len(object) > 4 {
			return [2]connectionWaitLogPatch{}, ErrConnectionWaitLogConfigInvalid
		}
		for field, value := range object {
			switch field {
			case "threshold_ms", "log_cooldown_ms":
				minimum, maximum := uint64(1), natx.MaxConnectionWaitThresholdMilliseconds
				if field == "log_cooldown_ms" {
					minimum, maximum = 0, natx.MaxConnectionWaitLogCooldownMilliseconds
				}
				number, valid := metricsScrapeInteger(value, minimum, maximum)
				if !valid {
					return [2]connectionWaitLogPatch{}, ErrConnectionWaitLogConfigInvalid
				}
				if field == "threshold_ms" {
					patches[index].threshold = &number
				} else {
					patches[index].cooldown = &number
				}
			case "log_enabled":
				flag, valid := value.(bool)
				if !valid {
					return [2]connectionWaitLogPatch{}, ErrConnectionWaitLogConfigInvalid
				}
				patches[index].enabled = &flag
			case "log_level":
				text, valid := value.(string)
				if !valid || text != "info" && text != "warn" {
					return [2]connectionWaitLogPatch{}, ErrConnectionWaitLogConfigInvalid
				}
				level := slog.LevelInfo
				if text == "warn" {
					level = slog.LevelWarn
				}
				patches[index].level = &level
			default:
				return [2]connectionWaitLogPatch{}, ErrConnectionWaitLogConfigInvalid
			}
		}
	}
	return patches, nil
}

// apply 业务作用：只覆盖本层显式等待叶子，保持全局至来源继承的其它原值。
// 参数说明：
// - config：该原来源及等待类别的独立完整配置。
// 返回：无；不修改patch或共享默认值，不执行日志或来源动作。
func (p connectionWaitLogPatch) apply(config *natx.ConnectionWaitLogConfig) {
	if p.threshold != nil {
		config.ThresholdMilliseconds = *p.threshold
	}
	if p.enabled != nil {
		config.Enabled = *p.enabled
	}
	if p.level != nil {
		config.Level = *p.level
	}
	if p.cooldown != nil {
		config.CooldownMilliseconds = *p.cooldown
	}
}

// Policy 业务作用：按实际原Source交付该计划内共享的等待政策，不通过名称或公开身份描述授予来源资格。
// 参数说明：
// - source：必须是显式目录中的原来源，复制句柄合法，同名新来源不接受。
// 返回：独立值句柄，修改公开句柄不改变计划，原Source的窗口及累计共享；零值计划或目录外来源拒绝。
func (p *ConnectionWaitLogPlan) Policy(source *natx.Source) (*natx.ConnectionWaitLogPolicy, error) {
	if p == nil || p.state == nil || source == nil {
		return nil, ErrConnectionWaitLogConfigInvalid
	}
	target := *source
	for _, policy := range p.state.policies {
		if policy.ValidateSource(&target) == nil {
			frozen := policy
			return &frozen, nil
		}
	}
	return nil, ErrConnectionWaitLogConfigInvalid
}

// String 业务作用：格式化等待配置计划时隐藏配置、来源目录和内部窗口。
// 参数说明: 无。
// 返回：固定类型标识，不读取来源或业务材料。
func (p ConnectionWaitLogPlan) String() string {
	return "napp.ConnectionWaitLogPlan"
}

// GoString 业务作用：详细格式化也保持等待配置计划及来源权限不透明。
// 参数说明: 无。
// 返回：与普通格式化相同的固定类型标识。
func (p ConnectionWaitLogPlan) GoString() string {
	return p.String()
}

// observeConnectionWaitLogConfig 业务作用：记录等待政策目录的固定准备、拒绝及恢复事实，不输出来源名称、配置值或原错误正文。
// 参数说明：
// - ctx：原任务元数据，nil只用于入口拒绝诊断。
// - version：原配置快照版本，独立Resolution为零。
// - completed：是否已交付完整政策计划。
// - err：原错误引用，仅比较固定哨兵，不调用其方法。
// 返回：准备和恢复INFO，结构及期限WARN，取消INFO，来源或异常ERROR；固定五类限频，不持配置或来源锁输出。
func observeConnectionWaitLogConfig(ctx context.Context, version uint64, completed bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if completed {
		for category := range connectionWaitLogConfigFaults {
			if event := connectionWaitLogConfigFaults[category].Recovery(); event.Emit {
				applicationLogger.InfoContext(ctx, "Connection wait log plan preparation recovered", "operation", "connection_wait_policy_recovered", "version", version, "category", category, "suppressed", event.Suppressed)
			}
		}
		applicationLogger.InfoContext(ctx, "Connection wait log plan prepared", "operation", "connection_wait_policy_prepared", "version", version)
		return
	}
	category, level, reason := 2, slog.LevelError, "source"
	switch err {
	case ErrConnectionWaitLogConfigInvalid, ErrConfigSnapshotInvalid:
		category, level, reason = 0, slog.LevelWarn, "invalid"
	case context.Canceled:
		category, level, reason = 1, slog.LevelInfo, "canceled"
	case context.DeadlineExceeded:
		category, level, reason = 3, slog.LevelWarn, "deadline_exceeded"
	case nil:
		category, reason = 4, "abnormal_exit"
	}
	if event := connectionWaitLogConfigFaults[category].Failure(); event.Emit {
		applicationLogger.Log(ctx, level, "Connection wait log plan preparation rejected", "operation", "connection_wait_policy_rejected", "version", version, "reason", reason, "suppressed", event.Suppressed)
	}
}
