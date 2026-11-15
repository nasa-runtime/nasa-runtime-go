package job

import (
	"context"
	_ "embed"
	"encoding/base64"
	"errors"
	"io"
	"log/slog"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/redis/go-redis/v9"
)

const MaxRunRecordBytes = 24 * 1024 * 1024

var (
	ErrRunRead         = errors.New("nadis/job: run read unavailable")
	ErrRunRecord       = errors.New("nadis/job: run record rejected")
	ErrRunRecordSource = errors.New("nadis/job: run record identity mismatch")
)

//go:embed lua/read_run.lua
var readRunScript string

type RunRecordDescription struct {
	Qualifier        string
	Namespace        string
	Shard            uint32
	RunID            string
	JobName          string
	WorkerName       string
	State            State
	LogicalFireAt    int64
	TriggeredAt      int64
	Attempt          int32
	AttemptToken     string
	Owner            string
	LeaseUntil       int64
	ResultCode       string
	ResultSummary    string
	ErrorType        string
	ErrorSummary     string
	ParameterPayload string
	SchemaID         string
	WireCodec        string
	FanoutID         string
	SnapshotID       string
	RootAttempt      int32
	CreateDeadlineAt int64
}

type RunRecord struct {
	description *RunRecordDescription
}

// ReadRun 业务作用：在原来源与明确分片内读取普通Run的同一原子投影，保留身份、执行权和结果的观测边界。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的调用，来源额度持续保留到命令、解释与日志真实退出。
// - shard：来自原索引或调度布局的明确分片，不搜索其它分片。
// - runID：32位小写hex运行身份，不裁剪或转换。
// 返回：完整不可变快照；记录干净缺席时nil、nil。布局、身份、字段、预算或读取失败固定拒绝，不创建marker、不改变Run，也不授予读取到的owner或token对应的执行权。
func (l *Layout) ReadRun(ctx context.Context, shard uint32, runID string) (record *RunRecord, err error) {
	if l == nil || l.state == nil {
		return nil, ErrLayout
	}
	keyspace := &Keyspace{
		state: l.state.keyspace,
	}
	key, err := keyspace.Run(shard, runID)
	if err != nil {
		return nil, err
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	s := l.state
	select {
	case s.source.slots <- struct{}{}:
	default:
		if decision := s.runReadBusy.Failure(); decision.Emit {
			jobLogger.Warn(
				"RedisJob run read capacity refused",
				"source_id", s.source.id,
				"layout_id", s.id,
				"operation", "run_read",
				"reason", "capacity",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return nil, ErrSourceBusy
	}
	// 取消不能释放仍在读取或解释大字段的调用额度，终态日志退出后才允许后续调用借用。
	defer func() {
		<-s.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			record, err = nil, ErrRunRead
		}
		s.observeRunRead(err)
	}()
	if decision := s.runReadBusy.Recovery(); decision.Emit {
		jobLogger.Info(
			"RedisJob run read capacity recovered",
			"source_id", s.source.id,
			"layout_id", s.id,
			"operation", "run_read",
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
	record, err = s.readRun(ctx, shard, runID, key)
	completed = true
	return record, err
}

// readRun 业务作用：先只读复验已有基础布局，再以同一脚本的预算预检与HMGET取得单Run投影。
// 参数说明：
// - ctx：已持有来源额度的原调用期限。
// - shard：冻结布局内的明确分片。
// - runID：已规范的查询身份。
// - key：由原Keyspace派生的完整Run键，不能替换为外部输入。
// 返回：完整受检投影或干净缺席；任何失败不交付部分字段，读取不补齐布局或修订持久状态。
func (s *layoutState) readRun(ctx context.Context, shard uint32, runID, key string) (*RunRecord, error) {
	marker, err := s.source.client.Get(ctx, s.marker).Result()
	if ctx.Err() != nil {
		return nil, ErrLayoutContext
	}
	if err == redis.Nil {
		return nil, ErrLayoutUnconfirmed
	}
	if err != nil {
		return nil, ErrRunRead
	}
	// 布局不明确时不能把另一份协议中的记录解释为当前Run，也不能以读取为由建立marker。
	if marker != s.description.Fingerprint {
		return nil, ErrLayoutMismatch
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	raw, err := s.source.client.Eval(ctx, readRunScript, []string{key}, MaxRunRecordBytes).Result()
	if ctx.Err() != nil {
		return nil, ErrLayoutContext
	}
	if err != nil {
		return nil, ErrRunRead
	}
	record, err := s.parseRunRecord(shard, runID, raw)
	if ctx.Err() != nil {
		return nil, ErrLayoutContext
	}
	return record, err
}

// parseRunRecord 业务作用：严格解释共同二十一个字段并核对查询身份，未知类型或残缺记录不能变成可使用的执行材料。
// 参数说明：
// - shard：原明确查询分片，完整jobName须按原布局映射到此分片。
// - runID：原查询身份，必须与记录runId一致。
// - raw：有预算保护的脚本原始响应，不执行任意对象方法。
// 返回：完整UTF8与共同整数域内的只读快照；空数组为缺席，字段或来源异常拒绝，无有损转换、Base64重编码或权限推断。
func (s *layoutState) parseRunRecord(shard uint32, runID string, raw any) (*RunRecord, error) {
	fields, ok := raw.([]any)
	if !ok {
		return nil, ErrRunRecord
	}
	if len(fields) == 0 {
		return nil, nil
	}
	if len(fields) != 21 {
		return nil, ErrRunRecord
	}
	var texts [21]string
	total := 0
	for index, field := range fields {
		if field == nil {
			continue
		}
		text, ok := field.(string)
		if !ok || len(text) > MaxRunRecordBytes-total || !utf8.ValidString(text) {
			return nil, ErrRunRecord
		}
		total += len(text)
		texts[index] = text
	}
	state, err := ParseState(texts[3])
	if err != nil || !canonicalName(texts[1]) || !canonicalName(texts[2]) {
		return nil, ErrRunRecord
	}
	keyspace := &Keyspace{
		state: s.keyspace,
	}
	actualShard, err := keyspace.ScheduleShard(texts[1])
	// 单次读取只覆盖此key，身份或分片不符时不能沿用字段中的owner/token到其它运行实例。
	if err != nil || actualShard != shard || texts[0] != runID {
		return nil, ErrRunRecordSource
	}
	var numbers [21]int64
	for _, index := range []int{4, 5, 6, 7, 9, 19, 20} {
		value, err := runRecordInteger(texts[index])
		if err != nil || (index == 6 || index == 19) && value > math.MaxInt32 {
			return nil, ErrRunRecord
		}
		numbers[index] = value
	}
	if texts[16] != "" {
		if _, err := ParseWireCodec(texts[16]); err != nil {
			return nil, ErrRunRecord
		}
	}
	// 投影保留原Base64文本；先限制编码长度，再有限解码验证，避免把无界参数或非规范文本带给调用方。
	if len(texts[14]) > base64.StdEncoding.EncodedLen(MaxPayloadBytes) || strings.ContainsAny(texts[14], "\r\n") {
		return nil, ErrRunRecord
	}
	decoder := base64.NewDecoder(base64.StdEncoding.Strict(), strings.NewReader(texts[14]))
	size, err := io.Copy(io.Discard, decoder)
	if err != nil || size > MaxPayloadBytes {
		return nil, ErrRunRecord
	}
	return &RunRecord{
		description: &RunRecordDescription{
			Qualifier:        s.source.qualifier,
			Namespace:        s.keyspace.config.Namespace,
			Shard:            shard,
			RunID:            texts[0],
			JobName:          texts[1],
			WorkerName:       texts[2],
			State:            state,
			LogicalFireAt:    numbers[4],
			TriggeredAt:      numbers[5],
			Attempt:          int32(numbers[6]),
			AttemptToken:     texts[7],
			Owner:            texts[8],
			LeaseUntil:       numbers[9],
			ResultCode:       texts[10],
			ResultSummary:    texts[11],
			ErrorType:        texts[12],
			ErrorSummary:     texts[13],
			ParameterPayload: texts[14],
			SchemaID:         texts[15],
			WireCodec:        texts[16],
			FanoutID:         texts[17],
			SnapshotID:       texts[18],
			RootAttempt:      int32(numbers[19]),
			CreateDeadlineAt: numbers[20],
		},
	}, nil
}

// runRecordInteger 业务作用：保留共同记录中缺数值为零的语义，同时拒绝有歧义或超出Lua精确域的文本。
// 参数说明：
// - text：原HMGET文本；空或缺失已统一为空串。
// 返回：空为零，其余须为规范十进制非负整数且不超过MaxPersistentInteger；非法文本固定拒绝。
func runRecordInteger(text string) (int64, error) {
	if text == "" {
		return 0, nil
	}
	value, err := strconv.ParseInt(text, 10, 64)
	if err != nil || value < 0 || value > MaxPersistentInteger || strconv.FormatInt(value, 10) != text {
		return 0, ErrRunRecord
	}
	return value, nil
}

// Description 业务作用：显式交付包含敏感结果与参数的独立Run观测值，不隐式解码业务载荷或推断执行资格。
// 参数说明: 无。
// 返回：完整描述副本；空或零快照拒绝，所有字段只代表该读取瞬间。
func (r *RunRecord) Description() (RunRecordDescription, error) {
	if r == nil || r.description == nil {
		return RunRecordDescription{}, ErrRunRecord
	}
	return *r.description, nil
}

// String 业务作用：默认格式化隔离Run身份、执行权、结果与载荷材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (r *RunRecord) String() string {
	return "RedisJobRunRecord"
}

// GoString 业务作用：详细格式化继续隔离Run的私有观测材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (r *RunRecord) GoString() string {
	return "RedisJobRunRecord"
}

// LogValue 业务作用：阻止结构日志隐式展开Run记录中的执行权、错误摘要和载荷。
// 参数说明: 无。
// 返回：固定日志摘要，不执行Redis读取。
func (r *RunRecord) LogValue() slog.Value {
	return slog.StringValue("RedisJobRunRecord")
}
