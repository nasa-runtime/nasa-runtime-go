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

const MaxFanoutShardRecordBytes = 24 * 1024 * 1024

var (
	ErrFanoutShardRead     = errors.New("nadis/job: fanout shard read unavailable")
	ErrFanoutShardRecord   = errors.New("nadis/job: fanout shard record rejected")
	ErrFanoutShardSource   = errors.New("nadis/job: fanout shard record identity mismatch")
	ErrFanoutShardProtocol = errors.New("nadis/job: fanout shard protocol mismatch")
)

//go:embed lua/read_fanout_shard.lua
var readFanoutShardScript string

type FanoutShardRecordDescription struct {
	Qualifier               string
	Namespace               string
	Bucket                  uint32
	ProtocolVersion         int32
	FanoutID                string
	RootRunID               string
	SnapshotID              string
	WorkerName              string
	ContractRevision        int64
	SchemaID                string
	WireCodec               WireCodec
	ShardIndex              int32
	ShardTotal              int32
	Seq                     int64
	ExecutionKey            string
	TargetNodeIdentity      string
	TargetStartupID         string
	AssignmentEpoch         int64
	AssignmentCount         int32
	State                   State
	Attempt                 int32
	AttemptToken            string
	Owner                   string
	LeaseUntil              int64
	ParameterPayload        string
	InboxMessageID          string
	ReceiptRetryCount       int32
	ReadyWakeupCount        int32
	OriginExecutorID        string
	ReceiptDeadlineAt       int64
	StartVisibleAt          int64
	TargetHeartbeatRevision int64
}

type FanoutShardRecord struct {
	keyspace    *keyspaceState
	description *FanoutShardRecordDescription
}

// ReadFanoutShard 业务作用：读取原稳定序号的完整shard投影，先封闭外来来源或协议，再有界观察assignment、租约及参数事实。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的原调用，来源额度覆盖真实读取、参数验证和终态日志。
// - fanoutID：原32字符小写hex批次身份，按冻结桶数自动定位。
// - seq：0至2147483646的明确稳定序号，实际记录还须满足seq等于shardIndex且小于shardTotal。
// 返回：保留原私有Keyspace的完整不可变观察，干净缺席为nil、nil；来源、协议、字段或预算不成立整体拒绝。公开投影不能转成另一来源的接收材料；不建立marker、确认inbox或解码业务JSON，也不授予读取到的owner、token或assignment对应的执行权。
func (l *Layout) ReadFanoutShard(ctx context.Context, fanoutID string, seq int64) (record *FanoutShardRecord, err error) {
	if l == nil || l.state == nil {
		return nil, ErrLayout
	}
	if seq < 0 || seq >= math.MaxInt32 {
		return nil, ErrIdentifier
	}
	s := l.state
	keyspace := &Keyspace{
		state: s.keyspace,
	}
	key, err := keyspace.FanoutShard(fanoutID, seq)
	if err != nil {
		return nil, err
	}
	executionKey, err := keyspace.ExecutionKey(fanoutID, seq)
	if err != nil {
		return nil, err
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	select {
	case s.source.slots <- struct{}{}:
	default:
		s.observeFanoutShardRead(ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	// 等待取消不代表底层调用或大参数验证已退出，额度保留到解释与终态日志真实结束。
	defer func() {
		<-s.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			record, err = nil, ErrFanoutShardRead
		}
		s.observeFanoutShardRead(err)
	}()
	if decision := s.fanoutShardReadBusy.Recovery(); decision.Emit {
		jobLogger.Info(
			"RedisJob fanout shard read capacity recovered",
			"source_id", s.source.id,
			"layout_id", s.id,
			"operation", "fanout_shard_read",
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
	// 恢复日志可能耗尽期限，失效调用不能开启新的marker或参数读取。
	if err := layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	record, err = s.readFanoutShard(ctx, fanoutID, seq, key, executionKey)
	completed = true
	return record, err
}

// readFanoutShard 业务作用：复验既有布局，并在原子读取前核对shard自带来源、协议及稳定业务身份。
// 参数说明：
// - ctx：已持来源额度的原总期限。
// - fanoutID：规范查询批次。
// - seq：原稳定序号。
// - key：原Keyspace派生的同桶记录键。
// - executionKey：原source、namespace、批次及序号派生的精确业务幂等身份。
// 返回：完整受检观察或干净缺席；布局和隐藏来源协议字段不明确时不读取大参数正文，不自动补齐持久字段。
func (s *layoutState) readFanoutShard(ctx context.Context, fanoutID string, seq int64, key, executionKey string) (*FanoutShardRecord, error) {
	markerRead, err := s.source.newFanoutReadAttempt(ctx, "get", s.marker)
	if err != nil {
		return nil, s.source.fanoutReadError(ctx, markerRead, err, ErrFanoutShardRead)
	}
	defer markerRead.finishDNSLookup()
	cmd := redis.NewStringCmd(markerRead, markerRead, s.marker)
	cmd.SetFirstKeyPos(1)
	_ = s.source.client.Process(markerRead, cmd)
	markerRead.finishDNSLookup()
	marker, err := cmd.Result()
	if err == redis.Nil {
		return nil, ErrLayoutUnconfirmed
	}
	if err := s.source.fanoutReadError(ctx, markerRead, err, ErrFanoutShardRead); err != nil {
		return nil, err
	}
	// 布局不匹配时不能沿另一份协议的记录推断assignment，也不能以读取为由建立marker。
	if marker != s.description.Fingerprint {
		return nil, ErrLayoutMismatch
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	raw, read, err := s.source.evalFanoutRead(ctx, readFanoutShardScript, []string{key},
		MaxFanoutShardRecordBytes,
		s.source.qualifier,
		strconv.FormatInt(int64(s.description.ProtocolVersion), 10),
		fanoutID,
		strconv.FormatInt(seq, 10),
		executionKey,
	)
	if err := s.source.fanoutReadError(ctx, read, err, ErrFanoutShardRead); err != nil {
		return nil, err
	}
	record, err := s.parseFanoutShardRecord(fanoutID, seq, executionKey, raw)
	if err == nil && ctx.Err() != nil {
		return nil, ErrLayoutContext
	}
	return record, err
}

// parseFanoutShardRecord 业务作用：整体复验原二十八字段和稳定身份，保留未领取token与历史token区别，不把参数或租约观察提升为执行资格。
// 参数说明：
// - fanoutID：原查询批次。
// - seq：原明确稳定序号。
// - executionKey：由冻结来源派生的业务幂等身份。
// - raw：预算预检后的真实脚本回复，不执行任意对象方法。
// 返回：完整UTF8、共同精确数字域及严格Base64内的独立观察；未知形状、身份或大参数非法整体拒绝，没有部分执行材料。
func (s *layoutState) parseFanoutShardRecord(fanoutID string, seq int64, executionKey string, raw any) (*FanoutShardRecord, error) {
	fields, ok := raw.([]any)
	if !ok {
		return nil, ErrFanoutShardRecord
	}
	if len(fields) == 0 {
		return nil, nil
	}
	if len(fields) == 1 {
		if name, ok := fields[0].(string); ok {
			switch name {
			case "SOURCE_MISMATCH", "IDENTITY_MISMATCH":
				return nil, ErrFanoutShardSource
			case "PROTOCOL_MISMATCH":
				return nil, ErrFanoutShardProtocol
			}
		}
	}
	if len(fields) != 28 {
		return nil, ErrFanoutShardRecord
	}
	limits := [...]int{
		32, 32, 32, 128, 16, 1024, 8, 16, 16, 16, 512,
		257, 128, 16, 16, 32, 16, 16, 1024, 16, base64.StdEncoding.EncodedLen(MaxPayloadBytes),
		41, 16, 16, 386, 16, 16, 16,
	}
	var texts [28]string
	total := 0
	for index, field := range fields {
		if field == nil {
			continue
		}
		text, ok := field.(string)
		if !ok || len(text) > limits[index] || len(text) > MaxFanoutShardRecordBytes-total || !utf8.ValidString(text) {
			return nil, ErrFanoutShardRecord
		}
		total += len(text)
		texts[index] = text
	}
	state, err := ParseState(texts[15])
	if err != nil || !canonicalRunID(texts[1]) || !canonicalRunID(texts[2]) || !canonicalName(texts[3]) || texts[5] == "" || !canonicalNameWithin(texts[11], MaxNodeIdentityBytes) || !canonicalName(texts[12]) || !canonicalNameWithin(texts[24], MaxExecutorIdentityBytes) {
		return nil, ErrFanoutShardRecord
	}
	codec, err := ParseWireCodec(texts[6])
	if err != nil {
		return nil, ErrFanoutShardRecord
	}
	var numbers [28]int64
	for _, index := range []int{4, 7, 8, 9, 13, 14, 16, 17, 19, 22, 23, 25, 26, 27} {
		value, err := runRecordInteger(texts[index])
		if err != nil {
			return nil, ErrFanoutShardRecord
		}
		switch index {
		case 7, 8, 14, 16, 22, 23:
			if value > math.MaxInt32 {
				return nil, ErrFanoutShardRecord
			}
		}
		numbers[index] = value
	}
	for _, index := range []int{4, 7, 8, 9, 13, 14, 16, 22, 23, 27} {
		// 初始epoch和attempt可以为零，但其合同字段必须实际存在，不能把残缺HASH解释为初次assignment。
		if texts[index] == "" {
			return nil, ErrFanoutShardRecord
		}
	}
	if numbers[4] == 0 || numbers[8] == 0 || numbers[14] == 0 || numbers[27] == 0 || numbers[7] >= numbers[8] {
		return nil, ErrFanoutShardRecord
	}
	// 查询身份和业务幂等身份须同时匹配，不能用另一个seq或其它namespace的参数执行当前业务。
	if texts[0] != fanoutID || numbers[9] != seq || numbers[7] != seq || texts[10] != executionKey {
		return nil, ErrFanoutShardSource
	}
	if state == StateRunning && (numbers[16] == 0 || numbers[17] == 0 || texts[18] == "" || numbers[19] == 0) {
		return nil, ErrFanoutShardRecord
	}
	if texts[21] != "" && !manualFireStreamID(texts[21]) {
		return nil, ErrFanoutShardRecord
	}
	// 保留原Base64正文，只做有界流式验证；不能因观察参数就分配另一份完整明文或调用业务解码器。
	if strings.ContainsAny(texts[20], "\r\n") {
		return nil, ErrFanoutShardRecord
	}
	decoder := base64.NewDecoder(base64.StdEncoding.Strict(), strings.NewReader(texts[20]))
	size, err := io.Copy(io.Discard, decoder)
	if err != nil || size > MaxPayloadBytes {
		return nil, ErrFanoutShardRecord
	}
	bucket, err := (&Keyspace{
		state: s.keyspace,
	}).FanoutBucket(fanoutID)
	if err != nil {
		return nil, ErrFanoutShardRecord
	}
	return &FanoutShardRecord{
		keyspace: s.keyspace,
		description: &FanoutShardRecordDescription{
			Qualifier:               s.source.qualifier,
			Namespace:               s.keyspace.config.Namespace,
			Bucket:                  bucket,
			ProtocolVersion:         s.description.ProtocolVersion,
			FanoutID:                texts[0],
			RootRunID:               texts[1],
			SnapshotID:              texts[2],
			WorkerName:              texts[3],
			ContractRevision:        numbers[4],
			SchemaID:                texts[5],
			WireCodec:               codec,
			ShardIndex:              int32(numbers[7]),
			ShardTotal:              int32(numbers[8]),
			Seq:                     numbers[9],
			ExecutionKey:            texts[10],
			TargetNodeIdentity:      texts[11],
			TargetStartupID:         texts[12],
			AssignmentEpoch:         numbers[13],
			AssignmentCount:         int32(numbers[14]),
			State:                   state,
			Attempt:                 int32(numbers[16]),
			AttemptToken:            texts[17],
			Owner:                   texts[18],
			LeaseUntil:              numbers[19],
			ParameterPayload:        texts[20],
			InboxMessageID:          texts[21],
			ReceiptRetryCount:       int32(numbers[22]),
			ReadyWakeupCount:        int32(numbers[23]),
			OriginExecutorID:        texts[24],
			ReceiptDeadlineAt:       numbers[25],
			StartVisibleAt:          numbers[26],
			TargetHeartbeatRevision: numbers[27],
		},
	}, nil
}

// Description 业务作用：显式交付参数、目标和执行权的历史观察副本，改写观察值不能改变原记录投影。
// 参数说明: 无。
// 返回：完整值副本，空句柄拒绝；不证明目标仍有效、消息仍在inbox或token仍有执行权。
func (r *FanoutShardRecord) Description() (FanoutShardRecordDescription, error) {
	if r == nil || r.description == nil {
		return FanoutShardRecordDescription{}, ErrFanoutShardRecord
	}
	return *r.description, nil
}

// String 业务作用：默认格式化不输出参数、执行权、assignment或目标身份。
// 参数说明: 无。
// 返回：固定类别摘要。
func (r FanoutShardRecord) String() string {
	return "job.FanoutShardRecord"
}

// GoString 业务作用：详细格式化仍保持shard执行材料不透明。
// 参数说明: 无。
// 返回：固定类别摘要。
func (r FanoutShardRecord) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式展开shard参数或执行权材料。
// 参数说明: 无。
// 返回：固定字符串属性，不执行读取或业务授权。
func (r FanoutShardRecord) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
