package job

import (
	"context"
	_ "embed"
	"errors"
	"strconv"
	"unicode/utf8"

	"github.com/redis/go-redis/v9"
)

var (
	ErrFanoutCancelBatchRead      = errors.New("nadis/job: fanout cancellation batch observation unavailable")
	ErrFanoutCancelBatchRecord    = errors.New("nadis/job: fanout cancellation batch metadata rejected")
	ErrFanoutCancelBatchMissing   = errors.New("nadis/job: fanout cancellation root absent")
	ErrFanoutCancelBatchState     = errors.New("nadis/job: fanout root is not cancelling")
	ErrFanoutCancelBatchStale     = errors.New("nadis/job: fanout cancellation cursor changed")
	ErrFanoutCancelBatchIdentity  = errors.New("nadis/job: fanout cancellation root identity changed")
	ErrFanoutCancelBatchIntent    = errors.New("nadis/job: fanout cancellation protection mismatch")
	ErrFanoutCancelBatchSource    = errors.New("nadis/job: fanout cancellation shard source mismatch")
	ErrFanoutCancelBatchProtocol  = errors.New("nadis/job: fanout cancellation shard protocol mismatch")
	ErrFanoutCancelBatchStorage   = errors.New("nadis/job: fanout cancellation control metadata inconsistent")
	ErrFanoutCancelBatchClock     = errors.New("nadis/job: fanout cancellation observation clock invalid")
	ErrFanoutCancelBatchLimit     = errors.New("nadis/job: fanout cancellation observation budget exceeded")
	ErrFanoutCancelBatchRetention = errors.New("nadis/job: fanout cancellation protection retention insufficient")
)

//go:embed lua/read_fanout_cancel_batch.lua
var readFanoutCancelBatchScript string

// ReadFanoutCancelBatch 业务作用：沿原完整取消保护只读冻结当前有界批次的路由和租约元数据，避免取消前读取或解释业务正文。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的原预算，来源额度覆盖真实读取、完整解释及最终日志。
// - fanoutID：原32字符小写hex批次身份，按冻结来源及桶数定位，不搜索其它命名空间。
// 返回：当前cursor范围及原七键/参数的不可变观察；当前保护、合同、来源、协议、类型或预算不成立整体拒绝。不创建marker、不推进游标、不确认消息、不取消业务或声明物理排干。
func (p *RuntimeProfile) ReadFanoutCancelBatch(ctx context.Context, fanoutID string) (batch *FanoutCancelBatch, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if !canonicalRunID(fanoutID) {
		return nil, ErrIdentifier
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	k := &Keyspace{state: s.layout.keyspace}
	rootKey, err := k.FanoutRoot(fanoutID)
	if err != nil {
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeFanoutCancelBatch(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			batch, err = nil, ErrFanoutCancelBatchRead
		}
		s.observeFanoutCancelBatch(batch, err)
	}()
	s.recoverFanoutCancelBatchCapacity()
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	// 观察只借既有配置声明，缺席或不匹配不能以读取为由创建另一套marker。
	marker, markerErr := s.layout.source.client.Get(ctx, s.marker).Result()
	if ctx.Err() != nil {
		completed = true
		return nil, ErrLayoutContext
	}
	if markerErr != nil {
		completed = true
		if markerErr == redis.Nil {
			return nil, ErrLayoutUnconfirmed
		}
		return nil, ErrFanoutCancelBatchRead
	}
	if marker != s.description.Fingerprint {
		completed = true
		return nil, ErrRuntimeProfileMismatch
	}
	root, readErr := s.layout.readFanoutRoot(ctx, fanoutID, rootKey)
	if readErr != nil {
		completed = true
		return nil, readErr
	}
	if root == nil {
		completed = true
		return nil, ErrFanoutCancelBatchMissing
	}
	v := *root.description
	if v.State != FanoutRootCancelling {
		completed = true
		return nil, ErrFanoutCancelBatchState
	}
	if v.ShardTotal < 0 || int64(v.ShardTotal) > MaxSnapshotMembers {
		completed = true
		return nil, ErrFanoutCancelBatchLimit
	}
	count := min(s.description.Config.FanoutCleanupBatchSize, v.ShardTotal-v.CancelCursor)
	keys, args, planErr := s.fanoutCancelMetadataPlan(v, count)
	if planErr != nil {
		completed = true
		return nil, ErrFanoutCancelBatchRecord
	}
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	// 游标或assignment可能在两次读取间变化，脚本只确认原范围，不自动换一批材料重试。
	raw, commandErr := s.layout.source.client.Eval(ctx, readFanoutCancelBatchScript, keys, args...).Result()
	if ctx.Err() != nil {
		batch, err = nil, ErrLayoutContext
	} else if commandErr != nil {
		batch, err = nil, ErrFanoutCancelBatchRead
	} else {
		batch, err = s.parseFanoutCancelBatch(raw, v, count)
		if ctx.Err() != nil {
			batch, err = nil, ErrLayoutContext
		}
	}
	completed = true
	return batch, err
}

// fanoutCancelMetadataPlan 业务作用：沿原完整保护派生指定有界范围的只读控制参数，保持普通批次与全量终态证据使用同一身份规则。
// 参数说明：
// - root：已经完整读取的原根合同及当前游标，不代表当前执行权。
// - count：从原游标开始的固定数量，不得越过原总数或1024项硬上限。
// 返回：原root/watch和逐片键、完整保护及逐片稳定身份参数；派生失败整体拒绝，不访问Redis或改变游标。
func (s *runtimeProfileState) fanoutCancelMetadataPlan(root FanoutRootRecordDescription, count int32) ([]string, []any, error) {
	if count < 0 || root.ShardTotal < 0 || int64(root.ShardTotal) > MaxSnapshotMembers || root.CancelCursor < 0 || root.CancelCursor > root.ShardTotal || count > root.ShardTotal-root.CancelCursor {
		return nil, nil, ErrFanoutCancelBatchRecord
	}
	keys, args, err := s.fanoutCancelPlan(root, root.CancelReason)
	if err != nil {
		return nil, nil, ErrFanoutCancelBatchRecord
	}
	args = append(args, strconv.FormatInt(int64(root.CancelCursor), 10), strconv.FormatInt(int64(count), 10), strconv.FormatInt(int64(s.layout.description.ProtocolVersion), 10), strconv.Itoa(MaxFanoutCancelBatchBytes))
	k := &Keyspace{state: s.layout.keyspace}
	for offset := int32(0); offset < count; offset++ {
		seq := int64(root.CancelCursor + offset)
		key, err := k.FanoutShard(root.FanoutID, seq)
		if err != nil {
			return nil, nil, ErrFanoutCancelBatchRecord
		}
		execution, err := k.ExecutionKey(root.FanoutID, seq)
		if err != nil {
			return nil, nil, ErrFanoutCancelBatchRecord
		}
		keys = append(keys, key)
		args = append(args, strconv.FormatInt(seq, 10), execution)
	}
	return keys, args, nil
}

// fanoutCancelBatchRefusal 业务作用：将只读取消观察的封闭拒绝映射为固定错误，不把异常正文作为身份或日志维度。
// 参数说明：
// - name：脚本返回的有界精确类别。
// 返回：已知拒绝对应固定错误；未知名称返回读取不可用，不交付部分观察。
func fanoutCancelBatchRefusal(name string) error {
	switch name {
	case "NOT_FOUND":
		return ErrFanoutCancelBatchMissing
	case "NOT_CANCELLING":
		return ErrFanoutCancelBatchState
	case "STALE":
		return ErrFanoutCancelBatchStale
	case "IDENTITY_MISMATCH":
		return ErrFanoutCancelBatchIdentity
	case "INTENT_MISMATCH":
		return ErrFanoutCancelBatchIntent
	case "SOURCE_MISMATCH":
		return ErrFanoutCancelBatchSource
	case "PROTOCOL_MISMATCH":
		return ErrFanoutCancelBatchProtocol
	case "STORAGE_MISMATCH":
		return ErrFanoutCancelBatchStorage
	case "CLOCK_MISMATCH":
		return ErrFanoutCancelBatchClock
	case "LIMIT":
		return ErrFanoutCancelBatchLimit
	case "RETENTION_LIMIT":
		return ErrFanoutCancelBatchRetention
	default:
		return ErrFanoutCancelBatchRead
	}
}

// cancelMetadataText 业务作用：限制元数据解释的累计字符串预算，拒绝通过任意对象方法展开非协议值。
// 参数说明：
// - raw：一个真实脚本字段。
// - limit：该字段的最大UTF-8字节数。
// - used：本次完整响应已消费字节数。
// 返回：合法原文本并更新预算；缺席按空文本保留无权威语义，类型、编码或预算非法整体拒绝。
func cancelMetadataText(raw any, limit int, used *int) (string, error) {
	if raw == nil {
		return "", nil
	}
	text, ok := raw.(string)
	if !ok || len(text) > limit || !utf8.ValidString(text) || len(text) > MaxFanoutCancelBatchBytes-*used {
		return "", ErrFanoutCancelBatchRecord
	}
	*used += len(text)
	return text, nil
}

// parseFanoutCancelBatch 业务作用：整体冻结当前取消控制与有序分片元数据，尾部异常不能交付可误用的前缀计划。
// 参数说明：
// - raw：只读脚本完整回复，包含固定根控制和原范围内逐片观察。
// - root：此前受检且已在脚本内再次比较的原根合同和cursor。
// - count：按原配置及剩余范围计算的固定条数。
// 返回：完整私有来源绑定及独立原键参数；拒绝、预算、字段或因果身份不成立整体失败，不推断物理完成。
func (s *runtimeProfileState) parseFanoutCancelBatch(raw any, root FanoutRootRecordDescription, count int32) (*FanoutCancelBatch, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 {
		return nil, ErrFanoutCancelBatchRead
	}
	name, ok := fields[0].(string)
	if !ok || len(name) > 32 {
		return nil, ErrFanoutCancelBatchRead
	}
	if name != "OK" {
		if len(fields) != 1 {
			return nil, ErrFanoutCancelBatchRead
		}
		return nil, fanoutCancelBatchRefusal(name)
	}
	if len(fields) != 13 {
		return nil, ErrFanoutCancelBatchRecord
	}
	used := len(name)
	snapshotID, err := cancelMetadataText(fields[3], 32, &used)
	if err != nil || !canonicalRunID(snapshotID) {
		return nil, ErrFanoutCancelBatchRecord
	}
	var numbers [11]int64
	for _, index := range []int{1, 2, 4, 5, 6, 7, 8, 9, 10} {
		text, textErr := cancelMetadataText(fields[index], 16, &used)
		if textErr != nil || text == "" {
			return nil, ErrFanoutCancelBatchRecord
		}
		numbers[index], err = runRecordInteger(text)
		if err != nil {
			return nil, ErrFanoutCancelBatchRecord
		}
	}
	if numbers[1] <= 0 || numbers[2] <= 0 || numbers[2] > numbers[1] || numbers[4] < numbers[2] || numbers[5] > int64(root.ShardTotal) {
		return nil, ErrFanoutCancelBatchRecord
	}
	terminal := int64(0)
	for _, value := range numbers[6:11] {
		if value > int64(root.ShardTotal)-terminal {
			return nil, ErrFanoutCancelBatchRecord
		}
		terminal += value
	}
	rows, ok := fields[11].([]any)
	if !ok || len(rows) != int(count) {
		return nil, ErrFanoutCancelBatchRecord
	}
	action, err := parseFanoutCancelActionMetadata(fields[12], root, numbers[1], numbers[2], numbers[4], &used)
	if err != nil {
		return nil, err
	}
	k := &Keyspace{state: s.layout.keyspace}
	indices, err := k.Fanout(root.Bucket)
	if err != nil {
		return nil, ErrFanoutCancelBatchRecord
	}
	rootKey, err := k.FanoutRoot(root.FanoutID)
	if err != nil {
		return nil, ErrFanoutCancelBatchRecord
	}
	v := FanoutCancelBatchDescription{
		Root:              root,
		Action:            action,
		SnapshotID:        snapshotID,
		Start:             root.CancelCursor,
		Count:             count,
		RedisNow:          numbers[1],
		ProtectedAt:       numbers[2],
		NextWatchAt:       numbers[4],
		CreatedShardCount: int32(numbers[5]),
		SuccessCount:      int32(numbers[6]),
		FailedCount:       int32(numbers[7]),
		DeadCount:         int32(numbers[8]),
		SkippedCount:      int32(numbers[9]),
		CancelledCount:    int32(numbers[10]),
		Shards:            make([]FanoutCancelShardMetadata, len(rows)),
		Keys: []string{
			rootKey,
			indices.Roots,
			indices.Completion,
			indices.GC,
			indices.Receipts,
			indices.Ready,
			indices.Leases,
		},
		Arguments: [7]string{
			root.FanoutID,
			root.CancelReason,
			strconv.FormatInt(s.description.Config.FanoutRetentionMillis, 10),
			strconv.FormatInt(int64(root.CancelCursor), 10),
			strconv.FormatInt(int64(count), 10),
			"redis-job-fanout",
			strconv.FormatInt(s.description.Config.MinScanIntervalMillis, 10),
		},
	}
	for index, raw := range rows {
		seq := int64(root.CancelCursor) + int64(index)
		execution, err := k.ExecutionKey(root.FanoutID, seq)
		if err != nil {
			return nil, ErrFanoutCancelBatchRecord
		}
		value, err := parseFanoutCancelShardMetadata(raw, seq, execution, &used)
		if err != nil {
			return nil, err
		}
		v.Shards[index] = value
		shard, err := k.FanoutShard(root.FanoutID, seq)
		if err != nil {
			return nil, ErrFanoutCancelBatchRecord
		}
		target := value.TargetNodeIdentity
		if !value.Exists {
			// 占位只定位原共同取消键，键缺席不是从未发布或没有在途业务的证明。
			target = "cancel"
		}
		inbox, err := k.FanoutInbox(root.FanoutID, target)
		if err != nil {
			return nil, ErrFanoutCancelBatchRecord
		}
		v.Keys = append(v.Keys, shard, inbox)
	}
	return &FanoutCancelBatch{state: &fanoutCancelBatchState{
		keyspace:    s.layout.keyspace,
		config:      s.description.Config,
		description: v,
	}}, nil
}

// parseFanoutCancelActionMetadata 业务作用：区分从未开始动作与已完整结束的取消动作修订，半写材料不能成为下一轮请求依据。
// 参数说明：
// - raw：同次原子观察的十项动作元数据。
// - root：原固定合同、总分片数及当前游标。
// - now：同次Redis时刻，历史动作不能来自未来。
// - protectedAt：原取消保护起点，动作不能早于封闭新执行权。
// - nextWatch：当前根与watch共同确认的再扫描时刻。
// - used：整个批次累计字符串预算。
// 返回：全部缺席对应初始零值，完整动作交付精确修订和结果；类型、时间、范围或完成事实不成立整体拒绝，不授予执行或重放权。
func parseFanoutCancelActionMetadata(raw any, root FanoutRootRecordDescription, now, protectedAt, nextWatch int64, used *int) (FanoutCancelActionMetadata, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) != 10 {
		return FanoutCancelActionMetadata{}, ErrFanoutCancelBatchRecord
	}
	var texts [10]string
	var numbers [10]int64
	for index := range fields {
		limit := 16
		if index == 1 {
			limit = 64
		}
		text, err := cancelMetadataText(fields[index], limit, used)
		if err != nil {
			return FanoutCancelActionMetadata{}, ErrFanoutCancelBatchRecord
		}
		texts[index] = text
		if index != 1 {
			if text == "" {
				return FanoutCancelActionMetadata{}, ErrFanoutCancelBatchRecord
			}
			numbers[index], err = runRecordInteger(text)
			if err != nil {
				return FanoutCancelActionMetadata{}, ErrFanoutCancelBatchRecord
			}
		}
	}
	if numbers[0] == 0 {
		for index := range texts {
			if index == 1 && texts[index] != "" || index != 1 && texts[index] != "0" {
				return FanoutCancelActionMetadata{}, ErrFanoutCancelBatchRecord
			}
		}
		return FanoutCancelActionMetadata{}, nil
	}
	first, count, total := numbers[4], numbers[5], int64(root.ShardTotal)
	nextCursor := first + count
	if nextCursor == total {
		nextCursor = 0
	}
	// 当前游标和watch必须保留最后完整动作的发布结果，外来进展不能隐式复用旧动作修订。
	if !snapshotDigestText(texts[1]) || numbers[2] < protectedAt || numbers[3] < numbers[2] || numbers[3] > now || first > total || count > total-first || count == 0 && first < total || numbers[8] > count || numbers[9] > count-numbers[8] || numbers[6] != nextCursor || numbers[6] != int64(root.CancelCursor) || numbers[7] < numbers[3] || numbers[7] != nextWatch {
		return FanoutCancelActionMetadata{}, ErrFanoutCancelBatchRecord
	}
	return FanoutCancelActionMetadata{
		Revision:     numbers[0],
		IntentDigest: texts[1],
		StartedAt:    numbers[2],
		CompletedAt:  numbers[3],
		Start:        int32(first),
		Count:        int32(count),
		NextCursor:   int32(numbers[6]),
		NextWatchAt:  numbers[7],
		Cancelled:    int32(numbers[8]),
		Signalled:    int32(numbers[9]),
	}, nil
}

// parseFanoutCancelShardMetadata 业务作用：区分当前缺席和完整受检分片控制，残缺终态不能被当作已证明归属的取消材料。
// 参数说明：
// - raw：当前一个分片的只读观察，不含参数正文。
// - seq：原cursor范围推导的稳定序号。
// - execution：原来源和稳定序号推导的业务幂等身份。
// - used：整个批次已消费的字符串字节数。
// 返回：完整元数据或明确当前缺席；字段、路由、整数或运行权威不成立整体拒绝，不分配执行权。
func parseFanoutCancelShardMetadata(raw any, seq int64, execution string, used *int) (FanoutCancelShardMetadata, error) {
	row, ok := raw.([]any)
	if !ok || len(row) == 0 {
		return FanoutCancelShardMetadata{}, ErrFanoutCancelBatchRecord
	}
	kind, err := cancelMetadataText(row[0], 8, used)
	if err != nil {
		return FanoutCancelShardMetadata{}, err
	}
	v := FanoutCancelShardMetadata{
		Seq:          seq,
		ExecutionKey: execution,
	}
	if kind == "ABSENT" && len(row) == 1 {
		return v, nil
	}
	if kind != "PRESENT" || len(row) != 20 {
		return FanoutCancelShardMetadata{}, ErrFanoutCancelBatchRecord
	}
	limits := [...]int{8, 16, 512, 257, 128, 16, 16, 16, 32, 16, 16, 386, 16, 41, 386, 16, 16, 16, 16, 32}
	var texts [20]string
	for index := 1; index < len(row); index++ {
		texts[index], err = cancelMetadataText(row[index], limits[index], used)
		if err != nil {
			return FanoutCancelShardMetadata{}, err
		}
	}
	if texts[1] != strconv.FormatInt(seq, 10) || texts[2] != execution || !canonicalNameWithin(texts[3], MaxNodeIdentityBytes) || !canonicalName(texts[4]) || !canonicalNameWithin(texts[14], MaxExecutorIdentityBytes) {
		return FanoutCancelShardMetadata{}, ErrFanoutCancelBatchRecord
	}
	state, err := ParseState(texts[8])
	if err != nil {
		return FanoutCancelShardMetadata{}, ErrFanoutCancelBatchRecord
	}
	var numbers [20]int64
	for _, index := range []int{5, 6, 7, 9, 10, 12, 15, 16, 17, 18} {
		if (index == 5 || index == 6 || index == 7 || index == 9 || index == 15 || index == 16) && texts[index] == "" {
			return FanoutCancelShardMetadata{}, ErrFanoutCancelBatchRecord
		}
		numbers[index], err = runRecordInteger(texts[index])
		if err != nil || (index == 7 || index == 9 || index == 15 || index == 16) && numbers[index] > 2147483647 {
			return FanoutCancelShardMetadata{}, ErrFanoutCancelBatchRecord
		}
	}
	if numbers[5] <= 0 || numbers[7] <= 0 || texts[13] != "" && !manualFireStreamID(texts[13]) {
		return FanoutCancelShardMetadata{}, ErrFanoutCancelBatchRecord
	}
	// 运行中观察必须保留完整owner/token/lease，取消材料不能把残缺控制当作可直接终态化的空闲分片。
	if state == StateRunning {
		if numbers[9] <= 0 || numbers[10] <= 0 || numbers[12] <= 0 || !canonicalNameWithin(texts[11], MaxExecutorIdentityBytes) {
			return FanoutCancelShardMetadata{}, ErrFanoutCancelBatchRecord
		}
	} else if texts[11] != "" || numbers[12] != 0 {
		return FanoutCancelShardMetadata{}, ErrFanoutCancelBatchRecord
	}
	var result ResultCode
	if texts[19] != "" {
		result, err = ParseResultCode(texts[19])
		if err != nil {
			return FanoutCancelShardMetadata{}, ErrFanoutCancelBatchRecord
		}
	}
	v.Exists = true
	v.TargetNodeIdentity, v.TargetStartupID = texts[3], texts[4]
	v.TargetHeartbeatRevision, v.AssignmentEpoch = numbers[5], numbers[6]
	v.AssignmentCount, v.State, v.Attempt = int32(numbers[7]), state, int32(numbers[9])
	v.AttemptToken, v.Owner, v.LeaseUntil = numbers[10], texts[11], numbers[12]
	v.InboxMessageID, v.OriginExecutorID = texts[13], texts[14]
	v.ReceiptRetryCount, v.ReadyWakeupCount = int32(numbers[15]), int32(numbers[16])
	v.CancelRequestedAt, v.FinishedAt, v.ResultCode = numbers[17], numbers[18], result
	return v, nil
}
