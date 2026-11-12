package napp

import (
	"context"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	core "nasa/namapper-core"
	"nasa/naml"
	notify "nasa/nanotify-core"
	"nasa/natx"
)

// NotificationStartup 保存一次应用启动的缺省通知归属；同一启动内的配置准备应复用此值。
// 它不表示SQL来源、应用Gate或渠道访问权限。
type NotificationStartup struct {
	state *notificationStartupState
}

type notificationStartupState struct {
	identity notify.NotificationIdentity
}

// NewNotificationStartup 业务作用：在应用准备配置前一次固定应用名及进程启动实例，避免每次解析生成不同归属。
// 参数说明：
// - application：显式应用名，去除首尾空白后必须非空；通知保留值沿核心128字符预算清理。
// 返回：本次调用时刻和当前PID组成的只读启动缺省，非法名称拒绝；不读取环境、创建Application或取得业务权限。
func NewNotificationStartup(application string) (NotificationStartup, error) {
	return newNotificationStartup(application, os.Getpid(), time.Now())
}

// newNotificationStartup 业务作用：将已经捕获的应用启动事实转换成稳定缺省，不受后续墙钟校正或配置刷新影响。
// 参数说明：
// - application：宿主明确指定的应用名。
// - processID：捕获的正进程号，范围与操作系统PID的32位无符号表示一致。
// - startedAt：本次应用启动墙钟时刻；早于Unix纪元时纳秒部分按零处理。
// 返回：有界名称与PID-纪元纳秒实例的固定值，零进程号或非法名称拒绝；不承诺跨主机唯一。
func newNotificationStartup(application string, processID int, startedAt time.Time) (NotificationStartup, error) {
	application = strings.TrimSpace(application)
	if application == "" || !utf8.ValidString(application) || processID <= 0 || uint64(processID) > 1<<32-1 {
		return NotificationStartup{}, ErrNotificationIdentityConfigInvalid
	}
	nanoseconds := "0"
	if seconds := startedAt.Unix(); seconds >= 0 {
		// 分开编码秒和纳秒，保留纪元后超过int64纳秒范围的启动时刻，不让UnixNano溢出改变实例归属。
		fraction := strconv.Itoa(startedAt.Nanosecond())
		nanoseconds = strings.TrimLeft(strconv.FormatInt(seconds, 10)+strings.Repeat("0", 9-len(fraction))+fraction, "0")
		if nanoseconds == "" {
			nanoseconds = "0"
		}
	}
	identity, err := notify.NewNotificationIdentity(notify.NotificationIdentityFields{
		Service:  application,
		Instance: strconv.Itoa(processID) + "-" + nanoseconds,
	})
	if err != nil {
		return NotificationStartup{}, err
	}
	return NotificationStartup{state: &notificationStartupState{identity: identity}}, nil
}

// ParseNotificationIdentityWithStartup 业务作用：为未使用完整观测身份的通知复用原应用启动缺省及同配置四项可选覆盖。
// 参数说明：
// - ctx：读取和交付的原预算及诊断任务元数据。
// - source：已求值的原Resolution，只读取grafana.observability.identity四项非空字符串。
// - startup：本次应用预先固定的缺省，不在解析时重新获取PID、时刻或环境。
// 返回：不可变四字段通知身份；缺失、空或非字符串覆盖沿启动缺省及可选nil规则处理，不执行完整指标或telemetry冲突校验。
func ParseNotificationIdentityWithStartup(ctx context.Context, source *naml.Resolution, startup NotificationStartup) (notify.NotificationIdentity, error) {
	if source == nil || source.Report().Nodes == 0 || startup.state == nil {
		observeNotificationIdentityConfig(ctx, 0, false, ErrNotificationIdentityConfigInvalid)
		return notify.NotificationIdentity{}, ErrNotificationIdentityConfigInvalid
	}
	frozen := *source
	return parseNotificationIdentityWithStartup(ctx, &frozen, startup, 0)
}

// NotificationIdentityWithStartup 业务作用：在固定快照内选择通知四项覆盖，同时保留同一次应用启动的缺省实例。
// 参数说明：
// - ctx：读取与交付的原预算。
// - startup：当前应用原启动缺省，配置换代时仍复用原值。
// 返回：原配置的独立身份；零快照或零启动值拒绝，不将任务标识或其它遥测字段作为通知身份。
func (s *ConfigSnapshot) NotificationIdentityWithStartup(ctx context.Context, startup NotificationStartup) (notify.NotificationIdentity, error) {
	if s == nil || s.version == 0 || s.resolution == nil || startup.state == nil {
		observeNotificationIdentityConfig(ctx, 0, false, ErrNotificationIdentityConfigInvalid)
		return notify.NotificationIdentity{}, ErrNotificationIdentityConfigInvalid
	}
	frozen, version := *s.resolution, s.version
	return parseNotificationIdentityWithStartup(ctx, &frozen, startup, version)
}

// parseNotificationIdentityWithStartup 业务作用：在同份原配置中选择非空字符串覆盖，并冻结核心清理后的通知身份。
// 参数说明：
// - ctx：原读取与交付预算。
// - source：宿主回调前捕获的原Resolution。
// - startup：入口按值固定的启动缺省句柄。
// - version：原快照版本，独立Resolution入口为零。
// 返回：完整身份或原错误，不发布部分值；可选环境和集群只由非空原字符串产生，清理后空字符串仍保留显式存在性。
func parseNotificationIdentityWithStartup(ctx context.Context, source *naml.Resolution, startup NotificationStartup, version uint64) (identity notify.NotificationIdentity, err error) {
	completed := false
	defer func() {
		observeNotificationIdentityConfig(ctx, version, completed && err == nil, err)
	}()
	if ctx == nil {
		return notify.NotificationIdentity{}, ErrNotificationIdentityConfigInvalid
	}
	if err := ctx.Err(); err != nil {
		return notify.NotificationIdentity{}, err
	}
	fields, err := startup.state.identity.Fields()
	if err != nil {
		return notify.NotificationIdentity{}, err
	}
	readContext := metricsBorrowContext{Context: ctx}
	for _, field := range []struct {
		name string
		text **string
	}{
		{
			name: "service_name",
			text: nil,
		},
		{
			name: "instance_id",
			text: nil,
		},
		{
			name: "environment",
			text: &fields.Environment,
		},
		{
			name: "cluster",
			text: &fields.Cluster,
		},
	} {
		value, found, err := source.Lookup(readContext, MetricsIdentityConfigPath+"."+field.name)
		if err != nil {
			return notify.NotificationIdentity{}, restoreMetricsFailure(err)
		}
		text, ok := value.(string)
		if !found || !ok || text == "" {
			continue
		}
		switch field.name {
		case "service_name":
			fields.Service = text
		case "instance_id":
			fields.Instance = text
		default:
			*field.text = &text
		}
	}
	prepared, err := notify.NewNotificationIdentity(fields)
	if err != nil {
		return notify.NotificationIdentity{}, err
	}
	// 所有覆盖和核心清理完成后才交付，取消或异常不会把半份身份带入通知计划。
	if err := ctx.Err(); err != nil {
		return notify.NotificationIdentity{}, err
	}
	completed = true
	return prepared, nil
}

// ParseSQLNotificationPlanWithStartupIdentity 业务作用：在同次入口固定启动归属、原配置与SQL规则目录，交付可显式装配的统一通知计划。
// 参数说明：
// - ctx：身份及规则准备共享的原预算。
// - source：身份覆盖、SQL规则和渠道引用的同份已求值配置。
// - sources：最多64个未绑定取池通知的原池与容量配置。
// - catalog：原静态Mapper目录，不能用同名新目录替代。
// - startup：当前应用固定的启动缺省。
// 返回：完整统一计划或原错误；不创建Application、SQL来源、队列或渠道任务。
func ParseSQLNotificationPlanWithStartupIdentity(ctx context.Context, source *naml.Resolution, sources []natx.SourceConfig, catalog *core.MapperMethodCatalog, startup NotificationStartup) (*SQLNotificationPlan, error) {
	if source == nil || source.Report().Nodes == 0 || catalog == nil || len(sources) > MaxConnectionAcquireAlertSources || startup.state == nil {
		observeSQLNotificationConfig(ctx, 0, false, ErrSQLNotificationConfigInvalid)
		return nil, ErrSQLNotificationConfigInvalid
	}
	frozen, methods, directory := *source, *catalog, append([]natx.SourceConfig(nil), sources...)
	return parseSQLNotificationPlanWithStartupIdentity(ctx, &frozen, directory, &methods, startup, 0)
}

// SQLNotificationPlanWithStartupIdentity 业务作用：让本快照的SQL通知规则与启动缺省覆盖一次冻结，保留原池、方法和渠道权威。
// 参数说明：
// - ctx：本次准备共用的原预算。
// - sources：当前原池目录及容量，不包含已绑定取池通知。
// - catalog：实际Mapper原静态目录。
// - startup：同一应用重复准备时复用的原启动缺省。
// 返回：同版本身份及三类SQL通知计划；无效快照或输入拒绝，不交付部分计划或运行资源。
func (s *ConfigSnapshot) SQLNotificationPlanWithStartupIdentity(ctx context.Context, sources []natx.SourceConfig, catalog *core.MapperMethodCatalog, startup NotificationStartup) (*SQLNotificationPlan, error) {
	if s == nil || s.version == 0 || s.resolution == nil || catalog == nil || len(sources) > MaxConnectionAcquireAlertSources || startup.state == nil {
		observeSQLNotificationConfig(ctx, 0, false, ErrSQLNotificationConfigInvalid)
		return nil, ErrSQLNotificationConfigInvalid
	}
	frozen, methods, directory, version := *s.resolution, *catalog, append([]natx.SourceConfig(nil), sources...), s.version
	return parseSQLNotificationPlanWithStartupIdentity(ctx, &frozen, directory, &methods, startup, version)
}

// parseSQLNotificationPlanWithStartupIdentity 业务作用：先从入口固定的启动与配置取得通知归属，再编译同份配置的完整SQL规则。
// 参数说明：
// - ctx：原共享预算。
// - source：入口固定的原Resolution。
// - sources：独立复制的原池目录。
// - catalog：入口固定的原Mapper目录。
// - startup：入口固定的启动缺省。
// - version：原快照版本，独立Resolution入口为零。
// 返回：身份和全部规则均通过后的计划；失败原样返回，不取得数据库或投递权限。
func parseSQLNotificationPlanWithStartupIdentity(ctx context.Context, source *naml.Resolution, sources []natx.SourceConfig, catalog *core.MapperMethodCatalog, startup NotificationStartup, version uint64) (*SQLNotificationPlan, error) {
	identity, err := parseNotificationIdentityWithStartup(ctx, source, startup, version)
	if err != nil {
		return nil, err
	}
	return parseSQLNotificationPlan(ctx, source, sources, catalog, identity, version)
}

// String 业务作用：阻止普通格式化展开应用名或PID及启动时刻组成的实例材料。
// 参数说明: 无。
// 返回：固定类型名。
func (s NotificationStartup) String() string {
	return "napp.NotificationStartup"
}

// GoString 业务作用：保持详细格式化与普通格式化相同的启动身份边界。
// 参数说明: 无。
// 返回：固定类型名，不展开私有状态。
func (s NotificationStartup) GoString() string {
	return s.String()
}

// LogValue 业务作用：让结构化诊断仅取得启动缺省类型，不隐式输出部署归属。
// 参数说明: 无。
// 返回：固定类型文本。
func (s NotificationStartup) LogValue() slog.Value {
	return slog.StringValue(s.String())
}
