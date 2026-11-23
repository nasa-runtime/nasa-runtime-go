package job

import (
	"context"
	_ "embed"
	"strconv"
	"strings"
)

//go:embed lua/native_fanout_creation_terminal.lua
var nativeFanoutCreationTerminalScript string

//go:embed lua/native_fanout_creation_cancel_terminal.lua
var nativeFanoutCreationCancelTerminalTemplate string

var nativeFanoutCreationCancelTerminalScript = strings.Replace(nativeFanoutCreationCancelTerminalTemplate,
	"-- UNCOMMITTED_CANCEL_SHARDS", readUncommittedFanoutCancelShardsScript, 1)

type nativeFanoutCreationProof struct {
	snapshotID string
	eventID    string
	built      int64
}

// readNativeFanoutCreationTerminal 业务作用：读取原生创建超时或提交前取消的唯一完成事实，允许普通槽协调未建全的原根。
// 参数说明：
// - ctx：已占用原来源额度的剩余期限。
// - k：原私有 Keyspace。
// - root：已验证当前终态的原桶根身份。
// 返回：完整原生创建终态及对应范围；缺少可信完成事实时保留原协调入口。
func (s *runtimeProfileState) readNativeFanoutCreationTerminal(ctx context.Context, k *Keyspace, root *FanoutRootRecordDescription) (*FanoutTerminalRecord, error) {
	v := fanoutTerminalIdentity(root)
	keys, args, err := s.nativeFanoutCreationTerminalPacket(k, v, "OBSERVE")
	if err != nil {
		return nil, err
	}
	script := nativeFanoutCreationTerminalScript
	if v.State == FanoutRootCancelled {
		script = nativeFanoutCreationCancelTerminalScript
		keys, args, err = appendNativeCreationCancelRange(k, v, keys, append(args, v.CancelReason))
		if err != nil {
			return nil, err
		}
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	raw, err := s.layout.source.client.Eval(ctx, script, keys, args...).Result()
	if ctx.Err() != nil {
		return nil, ErrLayoutContext
	}
	if err != nil {
		return nil, ErrFanoutRootRead
	}
	return s.parseNativeFanoutCreationTerminal(raw, v)
}

// appendNativeCreationCancelRange 业务作用：为提交前取消的终态、对账及回收追加全部原分片与执行索引。
// 参数说明：
// - k：同一原桶 Keyspace。
// - v：原取消根的固定物理范围。
// - keys：已派生的根、GC、完成与看门键。
// - args：原终态定位以及本次对账或回收参数。
// 返回：符合原槽验证顺序的物理键和执行坐标，原范围或派生不成立时拒绝。
func appendNativeCreationCancelRange(k *Keyspace, v FanoutTerminalDescription, keys []string, args []any) ([]string, []any, error) {
	if len(keys) != 4 || v.ShardTotal <= 0 || v.ShardTotal > MaxSnapshotMembers {
		return nil, nil, ErrFanoutRootRecord
	}
	indexes, err := k.Fanout(v.Bucket)
	if err != nil {
		return nil, nil, ErrFanoutRootSource
	}
	keys[1], keys[3] = keys[3], keys[1]
	keys = append(keys, indexes.Receipts, indexes.Ready, indexes.Leases)
	for seq := int64(0); seq < int64(v.ShardTotal); seq++ {
		shard, shardErr := k.FanoutShard(v.FanoutID, seq)
		execution, executionErr := k.ExecutionKey(v.FanoutID, seq)
		if shardErr != nil || executionErr != nil {
			return nil, nil, ErrFanoutRootSource
		}
		keys = append(keys, shard)
		args = append(args, execution)
	}
	return keys, args, nil
}

// nativeFanoutCreationTerminalPacket 业务作用：派生同一原桶的终态关键坐标，固定提交前终态的身份和原保留期。
// 参数说明：
// - k：原私有 Keyspace。
// - v：已核对的原桶根身份、截止与调度坐标。
// - mode：只读终态、对账发布或分批回收方式。
// 返回：原槽键和固定参数，派生失败时拒绝发送。
func (s *runtimeProfileState) nativeFanoutCreationTerminalPacket(k *Keyspace, v FanoutTerminalDescription, mode string) ([]string, []any, error) {
	root, rootErr := k.FanoutRoot(v.FanoutID)
	indexes, indexErr := k.Fanout(v.Bucket)
	if rootErr != nil || indexErr != nil {
		return nil, nil, ErrFanoutRootSource
	}
	config := s.description.Config
	keys := []string{root, indexes.GC, indexes.Completion, indexes.Roots}
	args := []any{
		v.FanoutID, v.RootRunID, strconv.FormatInt(int64(v.RootAttempt), 10), v.RootJobName,
		strconv.FormatUint(uint64(v.RootScheduleShard), 10), v.Qualifier, strconv.FormatInt(int64(v.ShardTotal), 10),
		strconv.FormatInt(v.ExpireAt, 10), strconv.FormatInt(config.FanoutRetentionMillis, 10),
		strconv.FormatInt(config.ClockDriftAllowanceMillis, 10), mode,
	}
	return keys, args, nil
}

// parseNativeFanoutCreationTerminal 业务作用：只将完整已核验的原生提交前终态绑定到普通根的后续协调。
// 参数说明：
// - raw：当前原桶的只读观察回执。
// - v：已读取的根身份、分片总数和保留截止。
// 返回：带实际完成坐标的私有证明或固定拒绝。取消前缺席位置只进入原逻辑取消数。
func (s *runtimeProfileState) parseNativeFanoutCreationTerminal(raw any, v FanoutTerminalDescription) (*FanoutTerminalRecord, error) {
	fields, ok := raw.([]any)
	if ok && len(fields) == 1 {
		if fields[0] == "UNSETTLED" {
			return nil, ErrFanoutRootWatchUnknown
		}
		return nil, ErrFanoutTerminalCoordination
	}
	if !ok || len(fields) != 8 || fields[0] != "OK" {
		return nil, ErrFanoutRootRecord
	}
	var values [4]int64
	for i := range values {
		value, err := fanoutDueNumber(fields[1+i])
		if err != nil {
			return nil, ErrFanoutRootRecord
		}
		values[i] = value
	}
	now, finished, expiry, reconciled := values[0], values[1], values[2], values[3]
	snapshot, snapshotOK := fields[5].(string)
	event, eventOK := fields[6].(string)
	built, err := fanoutDueNumber(fields[7])
	if finished <= 0 || now < finished || expiry != v.ExpireAt || expiry-finished != s.description.Config.FanoutRetentionMillis ||
		(reconciled != 0 && (reconciled < finished || reconciled > now)) || !snapshotOK || !canonicalRunID(snapshot) ||
		!eventOK || !manualFireStreamID(event) || err != nil || built > int64(v.ShardTotal) {
		return nil, ErrFanoutRootRecord
	}
	if v.State == FanoutRootCancelled {
		v.CreationCancelled, v.CancelledCount = true, v.ShardTotal
	} else {
		v.CreationTimedOut, v.ErrorType = true, "FANOUT_CREATE_TIMEOUT"
	}
	v.RedisNow, v.FinishedAt, v.ReconciledAt = now, finished, reconciled
	return &FanoutTerminalRecord{
		profile:     s,
		description: v,
		creation: nativeFanoutCreationProof{
			snapshotID: snapshot,
			eventID:    event,
			built:      built,
		},
	}, nil
}
