package job

import (
	"context"
	_ "embed"
	"encoding/base64"
	"errors"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

var (
	ErrExecution           = errors.New("nadis/job: execution context rejected")
	ErrExecutionRead       = errors.New("nadis/job: execution read unavailable")
	ErrExecutionRecord     = errors.New("nadis/job: execution reply rejected")
	ErrExecutionState      = errors.New("nadis/job: execution no longer running")
	ErrExecutionStaleOwner = errors.New("nadis/job: execution owner changed")
	ErrExecutionIdentity   = errors.New("nadis/job: execution identity mismatch")
	ErrExecutionContract   = errors.New("nadis/job: execution contract mismatch")
	ErrExecutionStorage    = errors.New("nadis/job: execution storage mismatch")
	ErrExecutionClock      = errors.New("nadis/job: execution clock mismatch")
	ErrExecutionFencing    = errors.New("nadis/job: execution fencing regressed")
	ErrExecutionLimit      = errors.New("nadis/job: execution material limit exceeded")
)

//go:embed lua/read_execution.lua
var readExecutionScript string

//go:embed lua/read_execution_marker.lua
var readExecutionMarkerScript string

// LoadExecution 业务作用：为仍持权的普通attempt原子读取并冻结业务执行材料，不能将普通只读观察快照直接当成执行上下文。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的总调用，实际命令、解析及最终日志退出前保留owner与来源责任。
// 返回：身份、合同、租约和载荷均通过门禁的冻结上下文；已受理的读取失败永久撤销本owner且无部分材料。成功后重复调用只复验本地窗口并交付原冻结对象，不延长租约、不执行Handler或创建全局去重责任。
func (a *RunAttempt) LoadExecution(ctx context.Context) (execution *Execution, err error) {
	if a == nil || a.state == nil {
		return nil, ErrRunAttempt
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	s := a.state
	s.mu.Lock()
	if s.preparing {
		s.mu.Unlock()
		return nil, ErrRunAttemptPreparing
	}
	err = s.authorityErrorLocked(time.Now())
	// 首次读取及其日志尚未退出时不能从缓存旁路交付；同owner真实调用责任仍须串行保留。
	if err == nil && s.busy {
		err = ErrRunAttemptBusy
	}
	if err == nil && s.execution != nil {
		value := s.execution
		s.mu.Unlock()
		return &Execution{state: value}, nil
	}
	if err != nil {
		s.mu.Unlock()
		if err == ErrRunAttemptBusy {
			s.observeAttempt(3)
		} else if err == ErrRunAttemptExpired {
			s.observeAttempt(2)
		}
		return nil, err
	}
	s.beginCallLocked(ctx)
	token, attempt := s.token, s.attempt
	s.mu.Unlock()
	held := false
	// owner与来源额度覆盖真实读取、完整解释及日志，取消或撤权不能提前释放仍在运行的责任。
	defer func() {
		if held {
			<-s.profile.layout.source.slots
		}
		s.endCall()
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			execution, err = nil, ErrExecutionRead
		}
		if err != nil {
			// 未取得完整且仍可用的执行材料时先关门，日志或真实调用责任仍继续保留。
			if err == ErrRunAttemptExpired {
				s.mu.Lock()
				s.expired, s.revoked = true, true
				s.mu.Unlock()
				s.observeAttempt(2)
			} else {
				s.revokeAttempt(err == ErrRunAttemptCancelled)
			}
			s.observeExecution(err)
		}
	}()
	select {
	case s.profile.layout.source.slots <- struct{}{}:
		held = true
	default:
		completed = true
		return nil, ErrSourceBusy
	}
	s.observeAttemptRecovery(3)
	err = s.readExecutionMarker(ctx, s.profile.layout.marker, s.profile.layout.description.Fingerprint, ErrLayoutMismatch)
	if err == nil {
		err = s.readExecutionMarker(ctx, s.profile.marker, s.profile.description.Fingerprint, ErrRuntimeProfileMismatch)
	}
	var loaded *executionState
	if err == nil {
		loaded, err = s.readExecution(ctx, token, attempt)
	}
	if err == nil {
		err = a.checkAfterCall(ctx)
	}
	if err == nil {
		s.observeExecution(nil)
		err = a.checkAfterCall(ctx)
	}
	if err == nil {
		s.mu.Lock()
		err = s.authorityErrorLocked(time.Now())
		if err == nil {
			// 全部验证通过后才发布冻结上下文，之后的缓存读取不再重解释可变化的持久载荷。
			s.execution = loaded
		}
		s.mu.Unlock()
	}
	if err == nil {
		execution = &Execution{state: loaded}
	}
	completed = true
	return execution, err
}

// readExecutionMarker 业务作用：只读核对既有基础或运行参数marker，缺席、类型或预算异常不能触发补建。
// 参数说明：
// - ctx：已保留owner与来源额度的原调用期限。
// - key：原私有布局确定的单key marker。
// - expected：原冻结合同指纹，不返回或记录存储正文。
// - mismatch：基础布局或运行参数对应的固定不一致错误。
// 返回：完整OK时nil；缺席、异常或不一致拒绝，不写marker，也不提供跨槽事务保证。
func (s *runAttemptState) readExecutionMarker(ctx context.Context, key, expected string, mismatch error) error {
	if err := layoutCallContext(ctx); err != nil {
		return err
	}
	raw, err := s.profile.layout.source.client.Eval(ctx, readExecutionMarkerScript, []string{key}, expected).Result()
	if ctx.Err() != nil {
		return ErrLayoutContext
	}
	if err != nil {
		return ErrExecutionRead
	}
	values, ok := raw.([]any)
	if !ok || len(values) != 1 {
		return ErrExecutionRecord
	}
	code, ok := values[0].(string)
	if !ok {
		return ErrExecutionRecord
	}
	switch code {
	case "OK":
		return nil
	case "ABSENT":
		return ErrLayoutUnconfirmed
	case "MISMATCH":
		return mismatch
	case "LIMIT":
		return ErrExecutionLimit
	default:
		return ErrExecutionRecord
	}
}

// readExecution 业务作用：提交原同槽身份及合同门禁读取，载荷与控制字段只能来自同一次原子响应。
// 参数说明：
// - ctx：原有界调用期限，不从此处重新起算租约窗口。
// - token：本owner真实领取的持久token。
// - attempt：同一次领取确认的attempt序号。
// 返回：完整受检执行材料；取消、命令或解析失败固定拒绝，不交付部分字段或延长本地窗口。
func (s *runAttemptState) readExecution(ctx context.Context, token int64, attempt int32) (*executionState, error) {
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	view := s.request.description
	definition := s.request.declaration.definition.description
	role, _ := definition.Concurrency.WireName()
	args := []any{
		view.RunID,
		view.JobName,
		view.WorkerName,
		view.ExecutorID,
		strconv.FormatInt(token, 10),
		strconv.FormatInt(int64(attempt), 10),
		view.Qualifier,
		strconv.FormatInt(int64(s.profile.layout.description.ProtocolVersion), 10),
		strconv.FormatInt(definition.DefinitionRevision, 10),
		strconv.FormatInt(definition.ContractRevision, 10),
		definition.SchemaID,
		definition.WireCodecs,
		role,
		strconv.Itoa(base64.StdEncoding.EncodedLen(int(s.profile.description.Config.MaxParameterBytes))),
		strconv.Itoa(MaxRunRecordBytes),
	}
	keys := []string{
		view.Keys[0],
		view.Keys[1],
		view.Keys[3],
		view.Keys[5],
		view.Keys[8],
	}
	raw, err := s.profile.layout.source.client.Eval(ctx, readExecutionScript, keys, args...).Result()
	if ctx.Err() != nil {
		return nil, ErrLayoutContext
	}
	if err != nil {
		return nil, ErrExecutionRead
	}
	return s.parseExecution(raw, token, attempt)
}

// parseExecution 业务作用：整体核对执行投影与原领取材料，再冻结已解码载荷，避免畸形或外来回复取得业务上下文。
// 参数说明：
// - raw：固定原子脚本的完整回复。
// - token：本owner已确认的原持久token。
// - attempt：原领取attempt序号。
// 返回：已复验的冻结材料。合法定时 Run 缺参时保留原 Schema 与编码，显式参数须通过原 Base64、JSON 及字节预算。
func (s *runAttemptState) parseExecution(raw any, token int64, attempt int32) (*executionState, error) {
	values, ok := raw.([]any)
	if !ok || len(values) == 0 {
		return nil, ErrExecutionRecord
	}
	code, ok := values[0].(string)
	if !ok || len(code) > 32 {
		return nil, ErrExecutionRecord
	}
	noParameter := code == "OK_NO_PARAMETER"
	if code != "OK" && !noParameter {
		if len(values) != 1 {
			return nil, ErrExecutionRecord
		}
		switch code {
		case "NOT_RUNNING":
			return nil, ErrExecutionState
		case "STALE_OWNER":
			return nil, ErrExecutionStaleOwner
		case "IDENTITY_MISMATCH":
			return nil, ErrExecutionIdentity
		case "CONTRACT_MISMATCH":
			return nil, ErrExecutionContract
		case "STORAGE_MISMATCH":
			return nil, ErrExecutionStorage
		case "CLOCK_MISMATCH":
			return nil, ErrExecutionClock
		case "LEASE_EXPIRED":
			return nil, ErrRunAttemptExpired
		case "FENCING_REGRESSION":
			return nil, ErrExecutionFencing
		case "LIMIT":
			return nil, ErrExecutionLimit
		case "CANCELLED":
			return nil, ErrRunAttemptCancelled
		default:
			return nil, ErrExecutionRecord
		}
	}
	expectedFields := 18
	if noParameter {
		expectedFields++
	}
	if len(values) != expectedFields {
		return nil, ErrExecutionRecord
	}
	limit := int(s.profile.description.Config.MaxParameterBytes)
	limits := [17]int{32, 128, 128, 16, 16, 16, 16, 386, 16, 16, 16, 1024, 8, base64.StdEncoding.EncodedLen(limit), 16, 128, 16}
	var texts [17]string
	total := 0
	// 长度预算先于UTF-8扫描，畸形回复不能用超量控制文本放大解释成本。
	for index, value := range values[1:18] {
		text, ok := value.(string)
		if !ok {
			return nil, ErrExecutionRecord
		}
		if len(text) > limits[index] || len(text) > MaxRunRecordBytes-total {
			return nil, ErrExecutionLimit
		}
		if !utf8.ValidString(text) {
			return nil, ErrExecutionRecord
		}
		total += len(text)
		texts[index] = text
	}
	var numbers [17]int64
	for _, index := range []int{3, 4, 5, 6, 8, 9, 10, 14, 16} {
		value, err := runRecordInteger(texts[index])
		if err != nil || texts[index] == "" {
			return nil, ErrExecutionRecord
		}
		numbers[index] = value
	}
	view := s.request.description
	definition := s.request.declaration.definition.description
	// 完整回复仍须绑定原私有声明，远端公开字符串不能自行替换已确认的执行身份。
	if texts[0] != view.RunID || texts[1] != view.JobName || texts[2] != view.WorkerName || texts[7] != view.ExecutorID || texts[15] != view.Qualifier {
		return nil, ErrExecutionIdentity
	}
	if numbers[5] != int64(attempt) || numbers[6] != token || numbers[9] != definition.DefinitionRevision || numbers[10] != definition.ContractRevision || texts[11] != definition.SchemaID {
		return nil, ErrExecutionContract
	}
	if numbers[16] <= 0 || numbers[8] <= numbers[16] || numbers[14] > int64(s.profile.layout.description.ProtocolVersion) {
		return nil, ErrExecutionRecord
	}
	codec, err := ParseWireCodec(texts[12])
	if err != nil {
		return nil, ErrExecutionRecord
	}
	var payload *Payload
	if noParameter {
		if texts[13] != "" {
			return nil, ErrExecutionRecord
		}
		// 原触发类型和逻辑时刻必须复算到当前 Run，避免损坏触发字段放开手工参数门禁。
		trigger, ok := values[18].(string)
		if !ok || len(trigger) > 16 {
			return nil, ErrExecutionRecord
		}
		id, err := (&Keyspace{state: s.profile.layout.keyspace}).ScheduledRunID(view.JobName, numbers[3], trigger)
		if err != nil || id != view.RunID {
			return nil, ErrExecutionRecord
		}
		// 定时触发的缺参是原始空字节，仍交付冻结合同；存在的正文必须走完整载荷校验。
		payload = &Payload{state: &payloadState{description: PayloadDescription{
			SchemaID: texts[11],
			Codec:    codec,
		}}}
	} else {
		if strings.ContainsAny(texts[13], "\r\n") {
			return nil, ErrExecutionRecord
		}
		body, err := base64.StdEncoding.Strict().DecodeString(texts[13])
		if err != nil {
			return nil, ErrExecutionRecord
		}
		payload, err = NewPayload(PayloadConfig{
			SchemaID: texts[11],
			Codec:    codec,
			Bytes:    body,
			MaxBytes: limit,
		})
		if err != nil {
			return nil, ErrExecutionRecord
		}
	}
	if err := (&Definition{state: s.request.declaration.definition}).ValidatePayload(payload); err != nil {
		return nil, ErrExecutionContract
	}
	return &executionState{
		owner: s,
		description: ExecutionDescription{
			Qualifier:          view.Qualifier,
			Namespace:          view.Namespace,
			Shard:              view.Shard,
			RunID:              view.RunID,
			JobName:            view.JobName,
			WorkerName:         view.WorkerName,
			LogicalFireAt:      numbers[3],
			TriggeredAt:        numbers[4],
			Attempt:            attempt,
			AttemptToken:       token,
			DefinitionRevision: numbers[9],
			ContractRevision:   numbers[10],
			SchemaID:           texts[11],
			WireCodec:          codec,
			ProtocolVersion:    int32(numbers[14]),
			PayloadSize:        payload.state.description.Size,
		},
		payload: payload.state,
	}, nil
}
