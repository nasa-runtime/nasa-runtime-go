package job

import (
	"context"
	_ "embed"
	"errors"
	"log/slog"
	"strconv"
)

const MaxRegistryGCExecutors = 16

var (
	ErrRegistryGCInput    = errors.New("nadis/job: registry GC declaration rejected")
	ErrRegistryGCUnknown  = errors.New("nadis/job: registry GC outcome unknown")
	ErrRegistryGCStorage  = errors.New("nadis/job: registry GC storage rejected")
	ErrRegistryGCIdentity = errors.New("nadis/job: registry GC identity rejected")
	ErrRegistryGCClock    = errors.New("nadis/job: registry GC clock rejected")
	ErrRegistryGCLimit    = errors.New("nadis/job: registry GC capability limit exceeded")
	errRegistryGCRead     = errors.New("nadis/job: registry GC marker observation unavailable")
)

//go:embed lua/registry_gc.lua
var registryGCScript string

type RegistryGCResult struct {
	ReclaimedExecutors uint32
	ExpiredCandidates  uint32
	RedisNow           int64
}

// RegistryGC 业务作用：显式推进有界两阶段执行器回收，保留首次观察宽限并在同一脚本内复验恢复后的当前主记录。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的原总期限，来源额度覆盖确认、脚本、解释与终态日志。
// - limit：每阶段1至16个执行器候选，不自动分批或重发；每记录最多256个能力反向字段及320个总字段。
// 返回：回收执行器坐标数、观察到的过期候选数和权威时刻。候选数包含既有GC成员，缺席主记录也计入回收坐标数；不冒充新建候选数或真实HASH删除数。已知门禁拒绝无部分结果，未知可能保留前序写入；不取消或等待Handler，不自动全源扫描。
func (p *RuntimeProfile) RegistryGC(ctx context.Context, limit uint32) (result RegistryGCResult, err error) {
	if p == nil || p.state == nil {
		return RegistryGCResult{}, ErrRuntimeProfile
	}
	if limit == 0 || limit > MaxRegistryGCExecutors {
		return RegistryGCResult{}, ErrRegistryGCInput
	}
	if err := layoutCallContext(ctx); err != nil {
		return RegistryGCResult{}, err
	}
	s := p.state
	// 全源回收必须沿冻结布局与宽限合同，不能在运行参数已变化后按另一套期限删除其它进程记录。
	if err := p.Confirm(ctx); err != nil {
		s.observeRegistryGC(RegistryGCResult{}, err)
		return RegistryGCResult{}, err
	}
	return s.collectRegistryGC(ctx, limit, false)
}

// collectRegistryGC 业务作用：在原登记槽推进有界回收，让受管节点沿现有合同继续收敛过期执行器。
// 参数说明：
// - ctx：覆盖容量、读写、解释和日志的原预算。受管调用携带共同准入。
// - limit：原阶段批量上限，调用方先行校验。
// - managed：按就绪节点的合同只读复验 marker，并在未决时保护该节点。
// 返回：已确认回收事实或固定拒绝。受管持久结果未知时先关闭共同准入，持有来源容量至真实退出。
func (s *runtimeProfileState) collectRegistryGC(ctx context.Context, limit uint32, managed bool) (result RegistryGCResult, err error) {
	keys, err := (&Keyspace{
		state: s.layout.keyspace,
	}).Registry()
	if err != nil {
		return RegistryGCResult{}, ErrRegistryGCInput
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeRegistryGC(RegistryGCResult{}, ErrSourceBusy)
		return RegistryGCResult{}, ErrSourceBusy
	}
	// 等待取消不能把仍可能删除记录的Lua解释为已经退出，真实命令及终态日志结束后才释放来源额度。
	defer func() {
		<-s.layout.source.slots
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = RegistryGCResult{}, ErrRegistryGCUnknown
			if managed && !sent {
				err = errRegistryGCRead
			}
		}
		if managed && err == ErrRegistryGCUnknown {
			// 已发送回收可能留下部分登记变更，日志阻塞期间也必须禁止节点开启新动作。
			protectOrdinaryUnknown(ctx, err)
		}
		s.observeRegistryGC(result, err)
	}()
	if decision := s.gcBusy.Recovery(); decision.Emit {
		jobLogger.Info(
			"RedisJob registry GC capacity recovered",
			"source_id", s.layout.source.id,
			"layout_id", s.layout.id,
			"operation", "registry_gc",
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
	if managed {
		if fanoutControlContextClosed(ctx) {
			completed = true
			return RegistryGCResult{}, ErrRuntimeNodeStopped
		}
		// 已就绪节点只采纳存在且相同的原合同，避免回收为了继续工作而补建共享标记。
		if err := s.readFanoutDeliveryMarkers(ctx); err != nil {
			completed = true
			if err == ErrFanoutDeliveryVerification {
				return RegistryGCResult{}, errRegistryGCRead
			}
			return RegistryGCResult{}, err
		}
	}
	// 恢复日志可能耗尽总期限，最后复验后才允许候选发布或删除。
	if err := layoutCallContext(ctx); err != nil {
		completed = true
		return RegistryGCResult{}, err
	}
	if managed && fanoutControlContextClosed(ctx) {
		// 最后一次只读复验可能与停止重叠；关闭后不得发布新候选或删除成员。
		completed = true
		return RegistryGCResult{}, ErrRuntimeNodeStopped
	}
	sent = true
	raw, commandErr := s.layout.source.client.Eval(ctx, registryGCScript, []string{keys.Executors, keys.GC},
		strconv.FormatInt(s.description.Config.RegistryGCGraceMillis, 10),
		strconv.FormatUint(uint64(limit), 10),
		keys.Prefix,
	).Result()
	if commandErr != nil {
		err = ErrRegistryGCUnknown
	} else {
		result, err = parseRegistryGC(raw, limit)
	}
	completed = true
	return result, err
}

// parseRegistryGC 业务作用：复验原三字段回收事实和每阶段预算，不让未知响应冒充全量清理。
// 参数说明：
// - raw：真实脚本原始回复，不执行其中任意对象方法。
// - limit：本次冻结的每阶段执行器上限。
// 返回：完整计数及时刻或固定拒绝；任一字段非法整体Unknown，不交付部分计数或清理证明。
func parseRegistryGC(raw any, limit uint32) (RegistryGCResult, error) {
	fields, ok := raw.([]any)
	if !ok {
		return RegistryGCResult{}, ErrRegistryGCUnknown
	}
	if len(fields) == 1 {
		name, ok := fields[0].(string)
		if !ok {
			return RegistryGCResult{}, ErrRegistryGCUnknown
		}
		switch name {
		case "STORAGE_MISMATCH":
			return RegistryGCResult{}, ErrRegistryGCStorage
		case "IDENTITY_MISMATCH":
			return RegistryGCResult{}, ErrRegistryGCIdentity
		case "CLOCK_MISMATCH":
			return RegistryGCResult{}, ErrRegistryGCClock
		case "CAPABILITY_LIMIT":
			return RegistryGCResult{}, ErrRegistryGCLimit
		}
	}
	if len(fields) != 3 {
		return RegistryGCResult{}, ErrRegistryGCUnknown
	}
	var numbers [3]int64
	for index := range fields {
		text, ok := fields[index].(string)
		if !ok || len(text) == 0 || len(text) > 16 {
			return RegistryGCResult{}, ErrRegistryGCUnknown
		}
		value, err := runRecordInteger(text)
		if err != nil || index < 2 && (value < 0 || value > int64(limit)) || index == 2 && value <= 0 {
			return RegistryGCResult{}, ErrRegistryGCUnknown
		}
		numbers[index] = value
	}
	return RegistryGCResult{
		ReclaimedExecutors: uint32(numbers[0]),
		ExpiredCandidates:  uint32(numbers[1]),
		RedisNow:           numbers[2],
	}, nil
}

// String 业务作用：默认格式化不自动展开回收时刻及数量事实。
// 参数说明: 无。
// 返回：固定类别摘要。
func (r RegistryGCResult) String() string {
	return "job.RegistryGCResult"
}

// GoString 业务作用：详细格式化仍要求显式读取回收事实。
// 参数说明: 无。
// 返回：固定类别摘要。
func (r RegistryGCResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式展开回收结果或权威时刻。
// 参数说明: 无。
// 返回：固定字符串属性。
func (r RegistryGCResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
