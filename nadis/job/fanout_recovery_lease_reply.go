package job

import (
	"math"
	"unicode/utf8"
)

// parseFanoutRecoveryLease 业务作用：核对实际回执内的根身份和共同执行合同，避免交付缺失或相互矛盾的撤权依据。
// 参数说明：
// - k：用于派生原普通调度分片的私有布局。
// - raw：原同桶观察命令的完整响应。
// - due：本次选用的原索引快照。
// - entry：源快照中复验过的原分片成员及截止点。
// 返回：完整的私有旧租约，陈旧或损坏时整体拒绝。输出仅公开业务定位，旧 owner 和 token 保留在私有观察内。
func (s *runtimeProfileState) parseFanoutRecoveryLease(k *Keyspace, raw any, due *FanoutDueDescription, entry FanoutDueEntry) (*FanoutRecoveryLease, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 {
		return nil, ErrFanoutRecoveryLeaseRecord
	}
	if len(fields) == 1 && fields[0] == "STALE" {
		return nil, ErrFanoutRecoveryLeaseStale
	}
	var text [19]string
	if len(fields) != len(text) || fields[0] != "OK" {
		return nil, ErrFanoutRecoveryLeaseRecord
	}
	limits := [...]int{2, 16, 16, 32, 16, 128, 16, 32, 128, 16, 1024, 8, 20, 16, 16, 16, 16, 16, MaxExecutorIdentityBytes}
	for i, item := range fields {
		value, ok := item.(string)
		if !ok || len(value) == 0 || len(value) > limits[i] || !utf8.ValidString(value) {
			return nil, ErrFanoutRecoveryLeaseRecord
		}
		text[i] = value
	}
	var numbers [19]int64
	for _, i := range []int{1, 4, 6, 9, 13, 14, 15, 16, 17} {
		value, err := fanoutDueNumber(text[i])
		if err != nil {
			return nil, ErrFanoutRecoveryLeaseRecord
		}
		numbers[i] = value
	}
	now, rootAttempt, scheduleShard, revision := numbers[1], numbers[4], numbers[6], numbers[9]
	total, epoch, attempt, started, token := numbers[13], numbers[14], numbers[15], numbers[16], numbers[17]
	state, stateErr := ParseFanoutRootState(text[2])
	policy, policyErr := ParseFanoutFailurePolicy(text[12])
	codec, codecErr := ParseWireCodec(text[11])
	rootID, idErr := FanoutID(text[3], rootAttempt)
	shard, shardErr := k.ScheduleShard(text[5])
	if stateErr != nil || policyErr != nil || codecErr != nil || idErr != nil || rootID != entry.FanoutID || shardErr != nil || int64(shard) != scheduleShard ||
		(state != FanoutRootCommitted && state != FanoutRootWaitingChildren && state != FanoutRootCancelling) || !canonicalRunID(text[7]) ||
		!canonicalName(text[8]) || !canonicalNameWithin(text[18], MaxExecutorIdentityBytes) || now < due.RedisNow ||
		revision <= 0 || total <= entry.Seq || total > int64(s.description.Config.FanoutMaxMembers) ||
		attempt <= 0 || attempt > math.MaxInt32 || started <= 0 || started >= entry.DueAt || token <= 0 {
		return nil, ErrFanoutRecoveryLeaseRecord
	}
	return &FanoutRecoveryLease{
		profile: s,
		description: FanoutRecoveryLeaseDescription{
			Qualifier:         due.Qualifier,
			Namespace:         due.Namespace,
			Bucket:            due.Bucket,
			FanoutID:          entry.FanoutID,
			Seq:               entry.Seq,
			LeaseUntil:        entry.DueAt,
			RedisNow:          now,
			RootState:         state,
			RootRunID:         text[3],
			RootAttempt:       int32(rootAttempt),
			RootJobName:       text[5],
			RootScheduleShard: shard,
			SnapshotID:        text[7],
			WorkerName:        text[8],
			ContractRevision:  revision,
			SchemaID:          text[10],
			WireCodec:         codec,
			FailurePolicy:     policy,
			ShardTotal:        int32(total),
			AssignmentEpoch:   epoch,
			Attempt:           int32(attempt),
			StartedAt:         started,
		},
		token: text[17],
		owner: text[18],
	}, nil
}
