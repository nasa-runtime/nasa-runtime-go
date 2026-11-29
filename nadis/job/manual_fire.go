package job

import (
	"context"
	_ "embed"
	"encoding/base64"
	"errors"
	"strconv"
	"strings"
)

var (
	ErrManualFireInput    = errors.New("nadis/job: manual fire declaration rejected")
	ErrManualFireRejected = errors.New("nadis/job: manual fire refused")
	ErrManualFireUnknown  = errors.New("nadis/job: manual fire outcome unknown")
)

//go:embed lua/manual_fire.lua
var manualFireScript string

type manualFirePlan struct {
	keys       []string
	args       []any
	runID      string
	visibility int64
	payload    *payloadState
}

// ManualFire 业务作用：在原冻结运行参数与来源内，以调用方requestId幂等创建普通Run、派发消息和可见性索引。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的调用，链路只用于已确认回执的日志关联，未知写入保留到真实收尾。
// - definition：来自原私有Keyspace的完整冻结定义，当前持久修订、摘要与派发合同必须仍一致。
// - requestID：共同规范请求名，同来源、namespace和任务内稳定派生同一runId。
// - payload：已冻结的合法载荷，Schema和codec须匹配定义，大小须在原运行参数上限内。
// 返回：完整创建或采用回执；已知拒绝返回固定类别与ErrManualFireRejected。命令、异常或畸形回复返回零结果与Unknown，可能已写入全部或部分事实；采用不补齐索引、不替换首次参数，不启动Handler或授予执行权。
func (p *RuntimeProfile) ManualFire(ctx context.Context, definition *Definition, requestID string, payload *Payload) (result ManualFireResult, err error) {
	if p == nil || p.state == nil {
		return ManualFireResult{}, ErrRuntimeProfile
	}
	if err := layoutCallContext(ctx); err != nil {
		return ManualFireResult{}, err
	}
	s := p.state
	plan, err := s.manualFirePlan(definition, requestID, payload)
	if err != nil {
		return ManualFireResult{}, err
	}
	// 基础布局及运行参数先各自确认，任何拒绝或未知都不能继续为另一份合同创建Run。
	bound := &RuntimeProfile{
		state: s,
	}
	if err := bound.Confirm(ctx); err != nil {
		return ManualFireResult{}, err
	}
	if err := layoutCallContext(ctx); err != nil {
		return ManualFireResult{}, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		if decision := s.manualBusy.Failure(); decision.Emit {
			jobLogger.Warn(
				"RedisJob manual fire capacity refused",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "manual_fire",
				"reason", "capacity",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return ManualFireResult{}, ErrSourceBusy
	}
	// 编码大载荷、实际写入与终态日志共享同一额度，等待超时不能释放尚未退出的写责任。
	defer func() {
		<-s.layout.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			result, err = ManualFireResult{}, ErrManualFireUnknown
		}
		s.observeManualFire(ctx, result, err)
	}()
	if decision := s.manualBusy.Recovery(); decision.Emit {
		jobLogger.Info(
			"RedisJob manual fire capacity recovered",
			"source_id", s.layout.source.id,
			"layout_id", s.layout.id,
			"operation", "manual_fire",
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
	// 原始字节已在载荷构造时冻结，只有拿到来源额度后才分配Base64，避免容量拒绝前并发扩大编码内存。
	plan.args[2] = base64.StdEncoding.EncodeToString(plan.payload.bytes)
	if err := layoutCallContext(ctx); err != nil {
		completed = true
		return ManualFireResult{}, err
	}
	raw, commandErr := s.layout.source.client.Eval(ctx, manualFireScript, plan.keys, plan.args...).Result()
	if commandErr != nil {
		result, err = ManualFireResult{}, ErrManualFireUnknown
	} else {
		result, err = parseManualFireReply(raw, plan.runID, plan.visibility)
	}
	completed = true
	return result, err
}

// manualFirePlan 业务作用：在任何持久副作用和大载荷编码前核对原定义身份、载荷合同与精确整数域，并冻结同slot创建计划。
// 参数说明：
// - definition：原Keyspace形成的不可变声明，字段相同不能替代私有来源身份。
// - requestID：已规范的业务幂等请求名，不裁剪或改写。
// - payload：冻结原始字节及Schema、编码声明。
// 返回：六个原键与十八项固定参数，Base64槽位留至持有来源额度后填入；非法声明固定拒绝，无部分可执行计划。
func (s *runtimeProfileState) manualFirePlan(definition *Definition, requestID string, payload *Payload) (manualFirePlan, error) {
	// 只有原私有来源身份能派发该定义，不能凭相同的描述值跨客户端或布局提交参数。
	if definition == nil || definition.state == nil || definition.state.source != s.layout.keyspace || !canonicalName(requestID) {
		return manualFirePlan{}, ErrManualFireInput
	}
	if err := definition.ValidatePayload(payload); err != nil || payload.state.description.Size > int(s.description.Config.MaxParameterBytes) {
		return manualFirePlan{}, ErrManualFireInput
	}
	d := &definition.state.description
	for _, value := range []int64{d.DefinitionRevision, d.ContractRevision} {
		if value <= 0 || value > MaxPersistentInteger {
			return manualFirePlan{}, ErrManualFireInput
		}
	}
	keyspace := &Keyspace{
		state: s.layout.keyspace,
	}
	shard, err := keyspace.ScheduleShard(d.Name)
	if err != nil {
		return manualFirePlan{}, ErrManualFireInput
	}
	runID, err := keyspace.ManualRunID(d.Name, requestID)
	if err != nil {
		return manualFirePlan{}, ErrManualFireInput
	}
	runKey, err := keyspace.Run(shard, runID)
	if err != nil {
		return manualFirePlan{}, ErrManualFireInput
	}
	jobKeys, err := keyspace.Job(shard, d.Name)
	if err != nil {
		return manualFirePlan{}, ErrManualFireInput
	}
	indexes, err := keyspace.Shard(shard)
	if err != nil {
		return manualFirePlan{}, ErrManualFireInput
	}
	dispatch, err := keyspace.Dispatch(shard, d.WorkerName)
	if err != nil {
		return manualFirePlan{}, ErrManualFireInput
	}
	codec, err := payload.state.description.Codec.WireName()
	if err != nil {
		return manualFirePlan{}, ErrManualFireInput
	}
	trigger, err := d.Trigger.WireName()
	if err != nil {
		return manualFirePlan{}, ErrManualFireInput
	}
	schedule, err := d.ScheduleType.WireName()
	if err != nil {
		return manualFirePlan{}, ErrManualFireInput
	}
	visibility := s.description.Config.VisibilityTimeoutMillis
	return manualFirePlan{
		keys: []string{
			jobKeys.Definition,
			runKey,
			indexes.Visible,
			dispatch,
			indexes.Completion,
			indexes.Control,
		},
		args: []any{
			runID,
			requestID,
			nil,
			payload.state.description.SchemaID,
			codec,
			strconv.FormatInt(visibility, 10),
			strconv.FormatUint(uint64(s.layout.description.ProtocolVersion), 10),
			strconv.FormatUint(uint64(shard), 10),
			d.Name,
			s.layout.source.qualifier,
			strconv.FormatInt(d.DefinitionRevision, 10),
			d.DefinitionDigest,
			d.WorkerName,
			d.WorkerKey,
			strconv.FormatInt(d.ContractRevision, 10),
			d.WireCodecs,
			trigger,
			schedule,
		},
		runID:      runID,
		visibility: visibility,
		payload:    payload.state,
	}, nil
}

// parseManualFireReply 业务作用：完整核对幂等创建回执与本次稳定身份，阻止畸形回复冒充消息已发布或已有Run已采用。
// 参数说明：
// - raw：写脚本的真实原始响应，不格式化任意对象。
// - runID：本次原计划派生的稳定身份。
// - visibility：冻结的可见性毫秒，创建时刻必须允许其处于共同精确整数域。
// 返回：完整创建或采用结果；已知单项拒绝带类别和固定拒绝错误，未知或字段不成立返回零结果及Unknown。
func parseManualFireReply(raw any, runID string, visibility int64) (ManualFireResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) < 1 || len(fields) > 4 {
		return ManualFireResult{}, ErrManualFireUnknown
	}
	name, ok := fields[0].(string)
	if !ok {
		return ManualFireResult{}, ErrManualFireUnknown
	}
	code, err := ParseManualFireCode(name)
	if err != nil {
		return ManualFireResult{}, ErrManualFireUnknown
	}
	if code != ManualFireCreated && code != ManualFireAdopted {
		if len(fields) != 1 {
			return ManualFireResult{}, ErrManualFireUnknown
		}
		return ManualFireResult{
			Code: code,
		}, ErrManualFireRejected
	}
	length := 2
	if code == ManualFireCreated {
		length = 4
	}
	if len(fields) != length {
		return ManualFireResult{}, ErrManualFireUnknown
	}
	returnedID, ok := fields[1].(string)
	if !ok || returnedID != runID {
		return ManualFireResult{}, ErrManualFireUnknown
	}
	result := ManualFireResult{
		Code:  code,
		RunID: runID,
	}
	if code == ManualFireCreated {
		text, ok := fields[2].(string)
		if !ok || len(text) == 0 || len(text) > 16 {
			return ManualFireResult{}, ErrManualFireUnknown
		}
		now, err := runRecordInteger(text)
		messageID, ok := fields[3].(string)
		if err != nil || now <= 0 || visibility > MaxPersistentInteger-now || !ok || !manualFireStreamID(messageID) {
			return ManualFireResult{}, ErrManualFireUnknown
		}
		result.RedisNow, result.MessageID = now, messageID
	}
	return result, nil
}

// manualFireStreamID 业务作用：只接纳完整规范Dispatch消息身份，截断或非法回执不能被用作已发布证据。
// 参数说明：
// - value：XADD交付的完整消息ID，不用服务端正文补齐或重新生成。
// 返回：两段uint64十进制且非0-0时true；非法、无界、非规范或部分身份拒绝。
func manualFireStreamID(value string) bool {
	if len(value) < 3 || len(value) > 41 || value == "0-0" {
		return false
	}
	first, second, ok := strings.Cut(value, "-")
	if !ok {
		return false
	}
	for _, part := range []string{first, second} {
		number, err := strconv.ParseUint(part, 10, 64)
		if err != nil || strconv.FormatUint(number, 10) != part {
			return false
		}
	}
	return true
}
