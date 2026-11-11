package napp

import (
	"context"
	"errors"
	"log/slog"

	"nasa/nalog"
	core "nasa/namapper-core"
	"nasa/naml"
)

const MapperSlowLogConfigPath = "sql.observability"

var ErrMapperSlowLogConfigInvalid = errors.New("napp: invalid mapper slow log configuration")
var mapperSlowLogConfigFaults [5]nalog.EventGate

type mapperSlowLogPatch struct {
	threshold  *uint64
	enabled    *bool
	level      *slog.Level
	cooldown   *uint64
	sql        *bool
	characters *int
}

// ParseMapperSlowLogPolicy 业务作用：从原已求值配置为原静态目录冻结慢阈值与逐叶日志继承，不跨配置或方法代际拼接资格。
// 参数说明：
// - ctx：读取、逐层验证及交付前的原预算，不重新求值或访问环境、数据库和材料。
// - source：固定Resolution，sql缺省时使用默认慢策略；只投影慢策略及其数据源、方法覆盖。
// - catalog：两个适配器将使用的原静态方法目录，覆盖只能引用其中的方法和数据源。
// 返回：可显式交给ClientConfig.SlowLogPolicy的完整政策；非法或取消不交付部分值，不自动创建client或配置其它SQL观测能力。
func ParseMapperSlowLogPolicy(ctx context.Context, source *naml.Resolution, catalog *core.MapperMethodCatalog) (*core.MapperSlowLogPolicy, error) {
	if source == nil || source.Report().Nodes == 0 || catalog == nil {
		observeMapperSlowLogConfig(ctx, 0, false, ErrMapperSlowLogConfigInvalid)
		return nil, ErrMapperSlowLogConfigInvalid
	}
	frozen, methods := *source, *catalog
	return parseMapperSlowLogPolicy(ctx, &frozen, &methods, 0)
}

// MapperSlowLogPolicy 业务作用：从当前固定快照投影原目录慢策略，后续配置发布不改变已经绑定的日志和指标阈值。
// 参数说明：
// - ctx：本次投影原预算及任务关联。
// - catalog：实际client使用的原静态目录，不按方法名称建立新目录。
// 返回：原配置与目录的完整政策；零值快照或无效目录拒绝，不读取其它快照或来源。
func (s *ConfigSnapshot) MapperSlowLogPolicy(ctx context.Context, catalog *core.MapperMethodCatalog) (*core.MapperSlowLogPolicy, error) {
	if s == nil || s.version == 0 || s.resolution == nil || catalog == nil {
		observeMapperSlowLogConfig(ctx, 0, false, ErrConfigSnapshotInvalid)
		return nil, ErrConfigSnapshotInvalid
	}
	frozen, methods, version := *s.resolution, *catalog, s.version
	return parseMapperSlowLogPolicy(ctx, &frozen, &methods, version)
}

// parseMapperSlowLogPolicy 业务作用：在同一份配置副本内解析全局、数据源及方法慢策略，先验完整覆盖资格再建立固定冷却状态。
// 参数说明：
// - ctx：原取消和任务元数据。
// - source：宿主回调之前已经复制的Resolution句柄。
// - catalog：宿主回调之前已经复制的原目录句柄。
// - version：原配置快照版本，独立Resolution入口为零，仅作固定诊断。
// 返回：整份政策或原错误；已知其它观测子树只确认对象形状，不解释其中的console、通知、错误或等待配置。
func parseMapperSlowLogPolicy(ctx context.Context, source *naml.Resolution, catalog *core.MapperMethodCatalog, version uint64) (policy *core.MapperSlowLogPolicy, err error) {
	defer func() {
		observeMapperSlowLogConfig(ctx, version, policy != nil && err == nil, err)
	}()
	if ctx == nil {
		return nil, ErrMapperSlowLogConfigInvalid
	}
	methods, err := catalog.Methods()
	if err != nil {
		return nil, ErrMapperSlowLogConfigInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// 配置读取层只接触固定错误外壳，宿主context的任意Error、Is或Unwrap不能在分类时改变原执行责任。
	value, found, err := source.Lookup(metricsBorrowContext{Context: ctx}, "sql")
	if err != nil {
		return nil, restoreMetricsFailure(err)
	}
	settings := map[string]any{}
	if found {
		sql, err := mapperSlowLogObject(value, []string{"observability"})
		if err != nil {
			return nil, err
		}
		if value, exists := sql["observability"]; exists {
			settings, err = mapperSlowLogObject(value, []string{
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
	global, err := mapperSlowLogChild(settings)
	if err != nil {
		return nil, err
	}
	sources, names := make(map[string]struct{}, len(methods)), make(map[string]struct{}, len(methods))
	for _, method := range methods {
		declaration, err := method.Description()
		if err != nil {
			return nil, ErrMapperSlowLogConfigInvalid
		}
		sources[declaration.Datasource], names[declaration.Method] = struct{}{}, struct{}{}
	}
	sourcePatches, err := mapperSlowLogOverrides(ctx, settings, "datasource_overrides", sources, []string{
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
	methodPatches, err := mapperSlowLogOverrides(ctx, settings, "method_overrides", names, []string{
		"slow_sql",
		"execution_error",
		"alerts",
	})
	if err != nil {
		return nil, err
	}
	base, milliseconds := core.DefaultMapperSlowLogConfig(), uint64(1000)
	global.apply(&base, &milliseconds)
	thresholds := core.MapperSlowThresholdConfig{DefaultMilliseconds: milliseconds}
	configs := make([]core.MapperSlowMethodLogConfig, 0, len(methods))
	for _, method := range methods {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		declaration, _ := method.Description()
		config, threshold := base, milliseconds
		sourcePatches[declaration.Datasource].apply(&config, &threshold)
		methodPatches[declaration.Method].apply(&config, &threshold)
		thresholds.Methods = append(thresholds.Methods, core.MapperSlowMethodThreshold{
			Method:       declaration.Method,
			Milliseconds: threshold,
		})
		configs = append(configs, core.MapperSlowMethodLogConfig{
			Method: declaration.Method,
			Config: config,
		})
	}
	limits, err := core.NewMapperSlowThresholds(catalog, thresholds)
	if err != nil {
		return nil, ErrMapperSlowLogConfigInvalid
	}
	prepared, err := core.NewMapperSlowLogPolicyWithMethods(catalog, limits, base, configs)
	if err != nil {
		return nil, ErrMapperSlowLogConfigInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return prepared, nil
}

// mapperSlowLogObject 业务作用：保持慢策略父级命名空间严格，已知其它子树仅保留对象边界而不取得其装配权威。
// 参数说明：
// - value：原配置已经复制的节点。
// - allowed：该父级允许的固定子树名，不由配置扩展。
// 返回：原副本中的对象；未知字段、null或非对象子树整体拒绝，内部叶子由各自能力入口解释。
func mapperSlowLogObject(value any, allowed []string) (map[string]any, error) {
	object, ok := value.(map[string]any)
	if !ok || len(object) > len(allowed) {
		return nil, ErrMapperSlowLogConfigInvalid
	}
	for name, child := range object {
		known := false
		for _, permitted := range allowed {
			if name == permitted {
				known = true
				break
			}
		}
		if _, ok := child.(map[string]any); !known || !ok {
			return nil, ErrMapperSlowLogConfigInvalid
		}
	}
	return object, nil
}

// mapperSlowLogOverrides 业务作用：只为原目录中已有来源或方法解析覆盖，目录外名称不能产生隐藏冷却状态。
// 参数说明：
// - ctx：逐项解析原预算。
// - settings：原观测配置对象。
// - name：固定datasource_overrides或method_overrides。
// - permitted：来自原静态目录的合法名称集合。
// - fields：该覆盖对象允许的固定子树。
// 返回：最多原目录容量的逐叶patch；缺省返回空，名称或任一patch非法整体拒绝。
func mapperSlowLogOverrides(ctx context.Context, settings map[string]any, name string, permitted map[string]struct{}, fields []string) (map[string]mapperSlowLogPatch, error) {
	value, found := settings[name]
	if !found {
		return nil, nil
	}
	object, ok := value.(map[string]any)
	if !ok || len(object) > len(permitted) {
		return nil, ErrMapperSlowLogConfigInvalid
	}
	patches := make(map[string]mapperSlowLogPatch, len(object))
	for key, value := range object {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		// 先确认完整目录资格，再允许对象参与继承，禁止按名称猜测其它来源或未来方法。
		if _, known := permitted[key]; !known {
			return nil, ErrMapperSlowLogConfigInvalid
		}
		object, err := mapperSlowLogObject(value, fields)
		if err != nil {
			return nil, err
		}
		patch, err := mapperSlowLogChild(object)
		if err != nil {
			return nil, err
		}
		patches[key] = patch
	}
	return patches, nil
}

// mapperSlowLogChild 业务作用：对六个慢配置叶子保留省略与显式值的区别，空对象不重置上层配置。
// 参数说明：
// - parent：已经确认父级命名空间的独立对象。
// 返回：经过完整类型和范围验证的patch；布尔、整数和小写封闭级别不隐式转换，null或未知叶子拒绝。
func mapperSlowLogChild(parent map[string]any) (mapperSlowLogPatch, error) {
	var patch mapperSlowLogPatch
	value, found := parent["slow_sql"]
	if !found {
		return patch, nil
	}
	object, ok := value.(map[string]any)
	if !ok || len(object) > 6 {
		return patch, ErrMapperSlowLogConfigInvalid
	}
	for name, value := range object {
		switch name {
		case "threshold_ms", "log_cooldown_ms", "max_sql_chars":
			minimum, maximum := uint64(1), core.MaxMapperSlowMilliseconds
			if name == "log_cooldown_ms" {
				minimum, maximum = 0, core.MaxMapperLogCooldownMilliseconds
			} else if name == "max_sql_chars" {
				minimum, maximum = core.MinMapperSQLLogCharacters, core.MaxMapperSQLLogCharacters
			}
			number, valid := metricsScrapeInteger(value, minimum, maximum)
			if !valid {
				return mapperSlowLogPatch{}, ErrMapperSlowLogConfigInvalid
			}
			switch name {
			case "threshold_ms":
				patch.threshold = &number
			case "log_cooldown_ms":
				patch.cooldown = &number
			case "max_sql_chars":
				characters := int(number)
				patch.characters = &characters
			}
		case "log_enabled", "include_sql":
			flag, valid := value.(bool)
			if !valid {
				return mapperSlowLogPatch{}, ErrMapperSlowLogConfigInvalid
			}
			if name == "log_enabled" {
				patch.enabled = &flag
			} else {
				patch.sql = &flag
			}
		case "log_level":
			text, valid := value.(string)
			if !valid {
				return mapperSlowLogPatch{}, ErrMapperSlowLogConfigInvalid
			}
			var level slog.Level
			switch text {
			case "info":
				level = slog.LevelInfo
			case "warn":
				level = slog.LevelWarn
			case "error":
				level = slog.LevelError
			default:
				return mapperSlowLogPatch{}, ErrMapperSlowLogConfigInvalid
			}
			patch.level = &level
		default:
			return mapperSlowLogPatch{}, ErrMapperSlowLogConfigInvalid
		}
	}
	return patch, nil
}

// apply 业务作用：只更新本层显式叶子，保留全局至数据源至方法继承的其它原值。
// 参数说明：
// - config：本方法的独立完整日志配置。
// - threshold：本方法原始毫秒阈值，与日志一同继承后交给核心冻结。
// 返回：无；不修改patch或共享默认配置，不执行日志、SQL或材料读取。
func (p mapperSlowLogPatch) apply(config *core.MapperSlowLogConfig, threshold *uint64) {
	if p.threshold != nil {
		*threshold = *p.threshold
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
	if p.sql != nil {
		config.IncludeSQL = *p.sql
	}
	if p.characters != nil {
		config.MaxSQLCharacters = *p.characters
	}
}

// observeMapperSlowLogConfig 业务作用：记录固定慢策略准备、拒绝和恢复，不输出配置键值、目录名称、SQL或外部错误。
// 参数说明：
// - ctx：原任务关联，nil只用于入口拒绝观察。
// - version：原配置快照版本，独立Resolution为零。
// - completed：是否已经交付完整政策。
// - err：原错误引用，只与固定哨兵比较，不调用其方法。
// 返回：准备及恢复INFO，配置和期限WARN，取消INFO，来源或异常ERROR；固定五类限频，不持配置锁输出。
func observeMapperSlowLogConfig(ctx context.Context, version uint64, completed bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if completed {
		for category := range mapperSlowLogConfigFaults {
			if event := mapperSlowLogConfigFaults[category].Recovery(); event.Emit {
				applicationLogger.InfoContext(ctx, "Mapper slow log policy preparation recovered", "operation", "mapper_slow_policy_recovered", "version", version, "category", category, "suppressed", event.Suppressed)
			}
		}
		applicationLogger.InfoContext(ctx, "Mapper slow log policy prepared", "operation", "mapper_slow_policy_prepared", "version", version)
		return
	}
	category, level, reason := 2, slog.LevelError, "source"
	switch err {
	case ErrMapperSlowLogConfigInvalid, ErrConfigSnapshotInvalid:
		category, level, reason = 0, slog.LevelWarn, "invalid"
	case context.Canceled:
		category, level, reason = 1, slog.LevelInfo, "canceled"
	case context.DeadlineExceeded:
		category, level, reason = 3, slog.LevelWarn, "deadline_exceeded"
	case nil:
		category, reason = 4, "abnormal_exit"
	}
	if event := mapperSlowLogConfigFaults[category].Failure(); event.Emit {
		applicationLogger.Log(ctx, level, "Mapper slow log policy preparation rejected", "operation", "mapper_slow_policy_rejected", "version", version, "reason", reason, "suppressed", event.Suppressed)
	}
}
