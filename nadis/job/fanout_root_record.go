package job

import (
	"context"
	_ "embed"
	"errors"
	"log/slog"
	"math"
	"unicode/utf8"

	"github.com/redis/go-redis/v9"
)

const MaxFanoutRootRecordBytes = 8 * 1024

var (
	ErrFanoutRootRead   = errors.New("nadis/job: fanout root read unavailable")
	ErrFanoutRootRecord = errors.New("nadis/job: fanout root record rejected")
	ErrFanoutRootSource = errors.New("nadis/job: fanout root record identity mismatch")
)

//go:embed lua/read_fanout_root.lua
var readFanoutRootScript string

type FanoutRootRecordDescription struct {
	Qualifier            string
	Namespace            string
	Bucket               uint32
	FanoutID             string
	State                FanoutRootState
	RootRunID            string
	RootAttempt          int32
	RootJobName          string
	RootScheduleShard    uint32
	WorkerName           string
	ContractRevision     int64
	SchemaID             string
	WireCodec            WireCodec
	ShardTotal           int32
	DeliveryCursor       int32
	ReceiptTimeoutMillis int64
	ReceiptMaxRetries    int32
	FailurePolicy        FanoutFailurePolicy
	ExpireAt             int64
	CleanupCursor        int32
	ReconciledAt         int64
	CancelReason         string
	CapabilityCursor     int32
	CancelCursor         int32
	CreateDeadlineAt     int64
	SchedulerQualifier   string
}

type FanoutRootRecord struct {
	keyspace    *keyspaceState
	description *FanoutRootRecordDescription
}

// ReadFanoutRoot 业务作用：按原批次身份的稳定桶原子读取根控制投影，来源、根attempt与路由不成立时拒绝混用。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的原调用，来源额度覆盖真实读取、完整解释及终态日志。
// - fanoutID：原32字符小写hex批次身份，自动按冻结桶数派生原查询键，不搜索其它桶。
// 返回：独立不可变观察，干净缺席时nil、nil；布局、身份、字段或预算不成立整体拒绝。不创建marker、不读取snapshotPayload、不更改根或授予监视、执行、取消和清理权限。
func (l *Layout) ReadFanoutRoot(ctx context.Context, fanoutID string) (record *FanoutRootRecord, err error) {
	if l == nil || l.state == nil {
		return nil, ErrLayout
	}
	s := l.state
	keyspace := &Keyspace{
		state: s.keyspace,
	}
	key, err := keyspace.FanoutRoot(fanoutID)
	if err != nil {
		return nil, err
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	select {
	case s.source.slots <- struct{}{}:
	default:
		s.observeFanoutRootRead(ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	// 取消不代表读取或解释已退出，来源额度必须保留到终态日志也真实结束。
	defer func() {
		<-s.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			record, err = nil, ErrFanoutRootRead
		}
		s.observeFanoutRootRead(err)
	}()
	if decision := s.fanoutRootReadBusy.Recovery(); decision.Emit {
		jobLogger.Info(
			"RedisJob fanout root read capacity recovered",
			"source_id", s.source.id,
			"layout_id", s.id,
			"operation", "fanout_root_read",
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
	// 恢复日志可能耗尽调用期限，原期限失效时不能开启新的marker或根读取。
	if err := layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	record, err = s.readFanoutRoot(ctx, fanoutID, key)
	completed = true
	return record, err
}

// readFanoutRoot 业务作用：只读复验既有布局，再通过同一脚本预检字段预算和读取原二十三字段。
// 参数说明：
// - ctx：已持有来源额度的原期限，不延长或重建。
// - fanoutID：原规范查询身份。
// - key：原Keyspace派生的完整根键，不接受外部替换。
// 返回：完整受检投影或干净缺席；布局不明确时不创建声明，取消不提前归还真实资源。
func (s *layoutState) readFanoutRoot(ctx context.Context, fanoutID, key string) (*FanoutRootRecord, error) {
	marker, err := s.source.client.Get(ctx, s.marker).Result()
	if ctx.Err() != nil {
		return nil, ErrLayoutContext
	}
	if err == redis.Nil {
		return nil, ErrLayoutUnconfirmed
	}
	if err != nil {
		return nil, ErrFanoutRootRead
	}
	// 另一份布局中的同名根不能被解释为当前监视器的控制材料，读取也不能自动补齐marker。
	if marker != s.description.Fingerprint {
		return nil, ErrLayoutMismatch
	}
	return s.readFanoutRootFields(ctx, fanoutID, key)
}

// readFanoutRootFields 业务作用：读取已确认布局中的有界根投影，供同来源的显式根控制入口复验身份。
// 参数说明：
// - ctx：调用方确认布局并取得来源额度后的原预算。
// - fanoutID：从原布局派生根键的规范身份。
// - key：原 Keyspace 派生的根 HASH 键。
// 返回：核对根身份后的完整控制投影或干净缺席，预算失效时不交付投影。
func (s *layoutState) readFanoutRootFields(ctx context.Context, fanoutID, key string) (*FanoutRootRecord, error) {
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	raw, err := s.source.client.Eval(ctx, readFanoutRootScript, []string{key}, MaxFanoutRootRecordBytes).Result()
	if ctx.Err() != nil {
		return nil, ErrLayoutContext
	}
	if err != nil {
		return nil, ErrFanoutRootRead
	}
	record, err := s.parseFanoutRootRecord(fanoutID, raw)
	if ctx.Err() != nil {
		return nil, ErrLayoutContext
	}
	return record, err
}

// parseFanoutRootRecord 业务作用：整体解释根控制字段，保留尚未初始化的可选游标而拒绝损坏来源、因果身份与越界进度。
// 参数说明：
// - fanoutID：原查询身份，记录及根Run和attempt派生结果必须完全相同。
// - raw：真实有界HMGET回复，不执行任意对象方法。
// 返回：共同UTF8及精确整数域内的不可变观察；空数组为缺席，非法或不完整记录整体拒绝，不从通知或旧状态猜测权限。
func (s *layoutState) parseFanoutRootRecord(fanoutID string, raw any) (*FanoutRootRecord, error) {
	fields, ok := raw.([]any)
	if !ok {
		return nil, ErrFanoutRootRecord
	}
	if len(fields) == 0 {
		return nil, nil
	}
	if len(fields) != 23 {
		return nil, ErrFanoutRootRecord
	}
	limits := [...]int{
		32, 16, 32, 16, 128, 16,
		128, 16, 1024, 8, 16, 16, 16, 16,
		32, 16, 16, 16, 4096, 16, 16, 16, 128,
	}
	var texts [23]string
	total := 0
	for index, field := range fields {
		if field == nil {
			continue
		}
		text, ok := field.(string)
		if !ok || !utf8.ValidString(text) || len(text) > limits[index] || len(text) > MaxFanoutRootRecordBytes-total {
			return nil, ErrFanoutRootRecord
		}
		total += len(text)
		texts[index] = text
	}
	state, err := ParseFanoutRootState(texts[1])
	if err != nil || !canonicalRunID(texts[2]) || !canonicalName(texts[4]) || !canonicalName(texts[6]) || texts[8] == "" {
		return nil, ErrFanoutRootRecord
	}
	codec, err := ParseWireCodec(texts[9])
	if err != nil {
		return nil, ErrFanoutRootRecord
	}
	policy, err := ParseFanoutFailurePolicy(texts[14])
	if err != nil {
		return nil, ErrFanoutRootRecord
	}
	var numbers [23]int64
	for _, index := range []int{3, 5, 7, 10, 11, 12, 13, 15, 16, 17, 19, 20, 21} {
		value, err := runRecordInteger(texts[index])
		if err != nil {
			return nil, ErrFanoutRootRecord
		}
		switch index {
		case 3, 5, 10, 11, 13, 16, 19, 20:
			if value > math.MaxInt32 {
				return nil, ErrFanoutRootRecord
			}
		}
		numbers[index] = value
	}
	if numbers[3] == 0 || numbers[7] == 0 || numbers[12] == 0 || numbers[21] == 0 {
		return nil, ErrFanoutRootRecord
	}
	for _, index := range []int{5, 10, 11, 13} {
		// 核心合同中的零值必须明确持久化，缺席不能被解释为空批次或初始调度分片。
		if texts[index] == "" {
			return nil, ErrFanoutRootRecord
		}
	}
	keyspace := &Keyspace{
		state: s.keyspace,
	}
	expectedID, err := FanoutID(texts[2], numbers[3])
	shard, shardErr := keyspace.ScheduleShard(texts[4])
	// 来源及根attempt必须完整一致，不能把另一批次、其它调度分片或外来source的游标用于当前控制动作。
	if err != nil || shardErr != nil || texts[0] != fanoutID || expectedID != fanoutID || texts[22] != s.source.qualifier || int64(shard) != numbers[5] {
		return nil, ErrFanoutRootSource
	}
	for _, index := range []int{11, 16, 19, 20} {
		if numbers[index] > numbers[10] {
			return nil, ErrFanoutRootRecord
		}
	}
	// 回收阶段沿已完成业务的原到期与控制投影继续保护旧写，不能因释放载荷而重新解释为未完成批次。
	terminal := state == FanoutRootSucceeded || state == FanoutRootPartialFailed || state == FanoutRootFailed || state == FanoutRootCancelled || state == FanoutRootCleaning || state == FanoutRootCleaned
	if terminal && numbers[15] == 0 || !terminal && (numbers[15] > 0 || numbers[16] > 0 || numbers[17] > 0) {
		return nil, ErrFanoutRootRecord
	}
	bucket, err := keyspace.FanoutBucket(fanoutID)
	if err != nil {
		return nil, ErrFanoutRootRecord
	}
	return &FanoutRootRecord{
		keyspace: s.keyspace,
		description: &FanoutRootRecordDescription{
			Qualifier:            s.source.qualifier,
			Namespace:            s.keyspace.config.Namespace,
			Bucket:               bucket,
			FanoutID:             texts[0],
			State:                state,
			RootRunID:            texts[2],
			RootAttempt:          int32(numbers[3]),
			RootJobName:          texts[4],
			RootScheduleShard:    shard,
			WorkerName:           texts[6],
			ContractRevision:     numbers[7],
			SchemaID:             texts[8],
			WireCodec:            codec,
			ShardTotal:           int32(numbers[10]),
			DeliveryCursor:       int32(numbers[11]),
			ReceiptTimeoutMillis: numbers[12],
			ReceiptMaxRetries:    int32(numbers[13]),
			FailurePolicy:        policy,
			ExpireAt:             numbers[15],
			CleanupCursor:        int32(numbers[16]),
			ReconciledAt:         numbers[17],
			CancelReason:         texts[18],
			CapabilityCursor:     int32(numbers[19]),
			CancelCursor:         int32(numbers[20]),
			CreateDeadlineAt:     numbers[21],
			SchedulerQualifier:   texts[22],
		},
	}, nil
}

// Description 业务作用：显式交付含来源与取消原因的根观察值，复制不改变原不可变投影。
// 参数说明: 无。
// 返回：完整值副本；空句柄拒绝，字段只代表读取瞬间，不证明当前仍可推进游标或回填根Run。
func (r *FanoutRootRecord) Description() (FanoutRootRecordDescription, error) {
	if r == nil || r.description == nil {
		return FanoutRootRecordDescription{}, ErrFanoutRootRecord
	}
	return *r.description, nil
}

// String 业务作用：默认格式化不输出根身份、来源、取消原因或控制字段。
// 参数说明: 无。
// 返回：固定类别摘要。
func (r FanoutRootRecord) String() string {
	return "job.FanoutRootRecord"
}

// GoString 业务作用：详细格式化仍保持根控制材料不透明。
// 参数说明: 无。
// 返回：固定类别摘要。
func (r FanoutRootRecord) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式展开根观察中的身份或业务原因。
// 参数说明: 无。
// 返回：固定字符串属性，不读取Redis或授权控制动作。
func (r FanoutRootRecord) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
