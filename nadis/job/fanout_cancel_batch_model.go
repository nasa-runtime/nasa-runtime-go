package job

import "log/slog"

const MaxFanoutCancelBatchBytes = 4 * 1024 * 1024

type FanoutCancelShardMetadata struct {
	Exists                  bool
	Seq                     int64
	ExecutionKey            string
	TargetNodeIdentity      string
	TargetStartupID         string
	TargetHeartbeatRevision int64
	AssignmentEpoch         int64
	AssignmentCount         int32
	State                   State `json:"State,omitempty"`
	Attempt                 int32
	AttemptToken            int64
	Owner                   string
	LeaseUntil              int64
	InboxMessageID          string
	OriginExecutorID        string
	ReceiptRetryCount       int32
	ReadyWakeupCount        int32
	CancelRequestedAt       int64
	FinishedAt              int64
	ResultCode              ResultCode `json:"ResultCode,omitempty"`
}

type FanoutCancelActionMetadata struct {
	Revision     int64
	IntentDigest string
	StartedAt    int64
	CompletedAt  int64
	Start        int32
	Count        int32
	NextCursor   int32
	NextWatchAt  int64
	Cancelled    int32
	Signalled    int32
}

type FanoutCancelBatchDescription struct {
	Root              FanoutRootRecordDescription
	Action            FanoutCancelActionMetadata
	SnapshotID        string
	Start             int32
	Count             int32
	RedisNow          int64
	ProtectedAt       int64
	NextWatchAt       int64
	CreatedShardCount int32
	SuccessCount      int32
	FailedCount       int32
	DeadCount         int32
	SkippedCount      int32
	CancelledCount    int32
	Shards            []FanoutCancelShardMetadata
	Keys              []string
	Arguments         [7]string
}

type FanoutCancelBatch struct {
	state *fanoutCancelBatchState
}

type fanoutCancelBatchState struct {
	keyspace    *keyspaceState
	config      RuntimeConfig
	description FanoutCancelBatchDescription
}

// Description 业务作用：显式交付原取消范围和当前路由、租约观察，缺席只表示读取瞬间没有物理键。
// 参数说明: 无。
// 返回：独立根、分片及原七参数/有序键副本；空句柄拒绝。计数不证明全部物理终态，缺席不证明从未发布或没有在途业务，材料不授予取消、执行、确认或清理权。
func (b *FanoutCancelBatch) Description() (FanoutCancelBatchDescription, error) {
	if b == nil || b.state == nil {
		return FanoutCancelBatchDescription{}, ErrFanoutCancelBatchRecord
	}
	v := b.state.description
	v.Shards = append([]FanoutCancelShardMetadata{}, v.Shards...)
	v.Keys = append([]string(nil), v.Keys...)
	return v, nil
}

// String 业务作用：默认格式化不披露根身份、取消原因或分片控制材料。
// 参数说明: 无。
// 返回：固定取消批次观察类别。
func (b FanoutCancelBatch) String() string {
	return "job.FanoutCancelBatch"
}

// GoString 业务作用：详细格式化仍保持取消路由和租约材料私有。
// 参数说明: 无。
// 返回：固定类别摘要。
func (b FanoutCancelBatch) GoString() string {
	return b.String()
}

// LogValue 业务作用：结构日志不隐式展开取消范围、业务原因、target或控制令牌。
// 参数说明: 无。
// 返回：固定字符串属性，不修改持久状态。
func (b FanoutCancelBatch) LogValue() slog.Value {
	return slog.StringValue(b.String())
}
