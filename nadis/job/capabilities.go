package job

import (
	"context"
	"errors"
	"log/slog"
	"strings"

	"github.com/redis/go-redis/v9"
)

const MaxCapabilityMasters = 64

var (
	ErrCapabilitiesUnavailable = errors.New("nadis/job: command metadata unavailable")
	ErrCapabilitiesUnsupported = errors.New("nadis/job: required command metadata incomplete")
	ErrCapabilitiesTopology    = errors.New("nadis/job: command probe topology rejected")
	ErrCapabilitiesSnapshot    = errors.New("nadis/job: command metadata snapshot rejected")
)

type CommandCapabilitiesDescription struct {
	Qualifier   string
	Namespace   string
	PubSubMode  PubSubMode
	Cluster     bool
	MasterCount int
	Commands    []string
	MasterIDs   []string
}

type CommandCapabilities struct {
	description *CommandCapabilitiesDescription
	origin      *keyspaceState
}

// ProbeCapabilities 业务作用：只读核对原来源所需命令的元数据，并在Cluster中复验全部主节点覆盖及探测前后slot目录。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的探测调用，整个同步探测持有原来源额度。
// 返回：完整不可变命令快照；缺命令、拓扑、读取或异常拒绝无部分材料。不创建marker或业务记录，不证明执行ACL、租约、时钟或完整节点资格，不自动重跑变化中的拓扑。
func (p *RuntimeProfile) ProbeCapabilities(ctx context.Context) (snapshot *CommandCapabilities, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	state := p.state
	select {
	case state.layout.source.slots <- struct{}{}:
	default:
		if decision := state.probeBusy.Failure(); decision.Emit {
			jobLogger.Warn(
				"RedisJob command probe capacity refused",
				"source_id", state.layout.source.id,
				"layout_id", state.layout.id,
				"operation", "job_capability_probe",
				"reason", "capacity",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return nil, ErrSourceBusy
	}
	// 单个同步探测不扇出组件goroutine，所有节点命令与日志真实退出前保留父来源额度。
	defer func() {
		<-state.layout.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			snapshot, err = nil, ErrCapabilitiesUnavailable
		}
		state.observeCapabilities(snapshot, err)
	}()
	if decision := state.probeBusy.Recovery(); decision.Emit {
		jobLogger.Info(
			"RedisJob command probe capacity recovered",
			"source_id", state.layout.source.id,
			"layout_id", state.layout.id,
			"operation", "job_capability_probe",
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
	snapshot, err = state.probeCapabilities(ctx)
	completed = true
	return snapshot, err
}

// probeCapabilities 业务作用：按冻结Pub/Sub模式选择完整命令集合，分别解释单逻辑端点或稳定目录下的全部主节点证据。
// 参数说明：
// - ctx：已经持有原来源额度的有界读取期限。
// 返回：全部证据成立的快照，或固定拒绝；缺少任何节点或命令都不交付部分启动材料。
func (s *runtimeProfileState) probeCapabilities(ctx context.Context) (*CommandCapabilities, error) {
	names := []string{
		"TIME", "EVALSHA", "EVAL", "XAUTOCLAIM", "XREADGROUP", "XGROUP", "HSET", "ZADD", "SADD",
	}
	if s.layout.description.PubSubMode == PubSubSharded {
		names = append(names, "SPUBLISH", "SSUBSCRIBE", "SUNSUBSCRIBE")
	} else {
		names = append(names, "PUBLISH", "SUBSCRIBE", "UNSUBSCRIBE")
	}
	description := CommandCapabilitiesDescription{
		Qualifier:   s.layout.source.qualifier,
		Namespace:   s.layout.keyspace.config.Namespace,
		PubSubMode:  s.layout.description.PubSubMode,
		MasterCount: 1,
		Commands:    names,
	}
	switch client := s.layout.source.client.(type) {
	case *redis.Client:
		if err := probeCommandInfo(ctx, client, names); err != nil {
			return nil, err
		}
		if err := probeMasterRole(ctx, client, true); err != nil {
			return nil, err
		}
	case *redis.ClusterClient:
		ids, err := probeClusterCommandInfo(ctx, client, names)
		if err != nil {
			return nil, err
		}
		description.Cluster, description.MasterIDs, description.MasterCount = true, ids, len(ids)
	default:
		return nil, ErrCapabilitiesUnavailable
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	return &CommandCapabilities{
		description: &description,
		origin:      s.layout.keyspace,
	}, nil
}

// probeCommandInfo 业务作用：一次请求固定命令集合并严格验证每个定义，防止部分元数据或其它命令冒充所需支持。
// 参数说明：
// - ctx：原探测期限，不为节点新建独立总预算。
// - client：原来源或其标准Cluster节点工厂管理的借用客户端。
// - names：由冻结模式选择的十二个精确命令名。
// 返回：全部定义完整时nil；nil或非法定义为不支持，读失败为固定不可用，正常取消为上下文拒绝，不输出底层正文。
func probeCommandInfo(ctx context.Context, client *redis.Client, names []string) error {
	if err := layoutCallContext(ctx); err != nil {
		return err
	}
	args := make([]any, 0, len(names)+2)
	args = append(args, "COMMAND", "INFO")
	for _, name := range names {
		args = append(args, name)
	}
	raw, err := client.Do(ctx, args...).Result()
	if ctx.Err() != nil {
		return ErrLayoutContext
	}
	if err == redis.Nil {
		return ErrCapabilitiesUnsupported
	}
	if err != nil {
		return ErrCapabilitiesUnavailable
	}
	return validateCommandInfo(raw, names)
}

// validateCommandInfo 业务作用：解释完整有序COMMAND INFO定义，未知形状不能被当成可运行的数据面命令。
// 参数说明：
// - raw：真实原始响应，不执行任意对象方法。
// - names：冻结请求顺序，用于逐项核对命令身份。
// 返回：十二项定义及身份全部成立时nil，其它情况固定不支持；元数据存在不代表执行ACL已授权。
func validateCommandInfo(raw any, names []string) error {
	rows, ok := raw.([]any)
	if !ok || len(rows) != len(names) {
		return ErrCapabilitiesUnsupported
	}
	for index, row := range rows {
		fields, ok := row.([]any)
		if !ok || len(fields) != 6 && len(fields) != 7 && len(fields) != 10 {
			return ErrCapabilitiesUnsupported
		}
		name, nameOK := fields[0].(string)
		arity, arityOK := fields[1].(int64)
		// Redis 系列服务对同一命令可能返回不同大小写，仍按固定顺序核对 ASCII 身份，拒绝 Unicode 折叠替换。
		if !nameOK || len(name) != len(names[index]) || !strings.EqualFold(name, names[index]) || !arityOK || arity == 0 {
			return ErrCapabilitiesUnsupported
		}
		flags, flagsOK := fields[2].([]any)
		if !flagsOK || len(flags) > 64 {
			return ErrCapabilitiesUnsupported
		}
		for _, rawFlag := range flags {
			flag, ok := rawFlag.(string)
			if !ok || len(flag) == 0 || len(flag) > 64 {
				return ErrCapabilitiesUnsupported
			}
		}
		for _, position := range fields[3:6] {
			if _, ok := position.(int64); !ok {
				return ErrCapabilitiesUnsupported
			}
		}
	}
	return nil
}

// Description 业务作用：交付命令表与节点覆盖的独立观测值，防止调用方改写原证据或将其误当执行授权。
// 参数说明: 无。
// 返回：完整描述和切片副本；零快照拒绝，结果只代表本次读取窗口。
func (s *CommandCapabilities) Description() (CommandCapabilitiesDescription, error) {
	if s == nil || s.description == nil {
		return CommandCapabilitiesDescription{}, ErrCapabilitiesSnapshot
	}
	value := *s.description
	value.Commands = append([]string(nil), value.Commands...)
	value.MasterIDs = append([]string(nil), value.MasterIDs...)
	return value, nil
}

// String 业务作用：默认格式化隔离来源和节点覆盖材料。
// 参数说明: 无。
// 返回：固定类型摘要，不交付来源或节点身份。
func (s *CommandCapabilities) String() string {
	return "RedisJobCommandCapabilities"
}

// GoString 业务作用：详细格式化时保持命令证据的默认隔离。
// 参数说明: 无。
// 返回：固定类型摘要，不展开私有材料。
func (s *CommandCapabilities) GoString() string {
	return "RedisJobCommandCapabilities"
}

// LogValue 业务作用：防止结构日志隐式交付来源及节点目录。
// 参数说明: 无。
// 返回：固定类型日志值，显式观察应通过Description。
func (s *CommandCapabilities) LogValue() slog.Value {
	return slog.StringValue("RedisJobCommandCapabilities")
}

// observeCapabilities 业务作用：记录有界命令探测的拒绝、元数据确认及恢复，不让参数确认代替命令证据或节点准入。
// 参数说明：
// - snapshot：本次完整快照，失败时为nil。
// - err：固定读取结局，不输出任意服务端或驱动正文。
// 返回：锁外组件日志只含本地关联与节点数量；取消不升级错误，恢复不证明租约或运行资格成立。
func (s *runtimeProfileState) observeCapabilities(snapshot *CommandCapabilities, err error) {
	if err != nil {
		if err == ErrLayoutContext {
			return
		}
		index, reason, level := 0, "unavailable", slog.LevelError
		if err == ErrCapabilitiesUnsupported {
			index, reason = 1, "command_metadata"
		} else if err == ErrCapabilitiesTopology {
			index, reason, level = 2, "topology", slog.LevelWarn
		}
		if decision := s.probe[index].Failure(); decision.Emit {
			jobLogger.Log(
				context.Background(), level, "RedisJob command probe refused",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "job_capability_probe",
				"reason", reason,
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	for index := range s.probe {
		if decision := s.probe[index].Recovery(); decision.Emit {
			jobLogger.Info(
				"RedisJob command metadata recovered",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "job_capability_probe",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
	}
	jobLogger.Info(
		"RedisJob command metadata confirmed",
		"source_id", s.layout.source.id,
		"layout_id", s.layout.id,
		"operation", "job_capability_probe",
		"master_count", snapshot.description.MasterCount,
		"cluster", snapshot.description.Cluster,
	)
}
