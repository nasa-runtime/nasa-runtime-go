package job

import "log/slog"

type FanoutReadyPromotionRequestDescription struct {
	Qualifier               string
	Namespace               string
	Bucket                  uint32
	ProtocolVersion         int32
	FanoutID                string
	RootRunID               string
	RootAttempt             int32
	RootJobName             string
	RootScheduleShard       uint32
	SnapshotID              string
	Seq                     int64
	ShardTotal              int32
	ExecutionKey            string
	WorkerName              string
	ContractRevision        int64
	SchemaID                string
	WireCodec               WireCodec
	TargetNodeIdentity      string
	TargetStartupID         string
	TargetHeartbeatRevision int64
	OriginExecutorID        string
	AssignmentEpoch         int64
	AssignmentCount         int32
	InboxMessageID          string
	Attempt                 int32
	AttemptToken            string
	ReceiptRetryCount       int32
	ReceiptDeadlineAt       int64
	ReadyWakeupCount        int32
	StartVisibleAt          int64
	ReadyMaxWakeups         int32
	MinScanIntervalMillis   int64
	MaxScanIntervalMillis   int64
	FailurePolicy           FanoutFailurePolicy
	Keys                    [3]string
	Arguments               [8]string
	IntentDigest            string
}

type FanoutReadyPromotionRequest struct {
	state *fanoutReadyPromotionRequestState
}

// Description 业务作用：显式交付已接收分片的原唤醒坐标、运行配置和历史见证，不把材料解释为当前发送资格。
// 参数说明: 无。
// 返回：固定数组与有界字段的独立值副本；空或反序列化句柄拒绝，不读取持久状态或业务正文。
func (r *FanoutReadyPromotionRequest) Description() (FanoutReadyPromotionRequestDescription, error) {
	if r == nil || r.state == nil {
		return FanoutReadyPromotionRequestDescription{}, ErrFanoutReadyPromotionRequest
	}
	return r.state.description, nil
}

// String 业务作用：默认格式化隐藏根、目标、消息和唤醒意图。
// 参数说明: 无。
// 返回：固定请求类别，不访问Redis或披露控制定位。
func (r FanoutReadyPromotionRequest) String() string {
	return "job.FanoutReadyPromotionRequest"
}

// GoString 业务作用：详细格式化同样保持唤醒材料及私有来源不透明。
// 参数说明: 无。
// 返回：固定请求类别，不取得持久发送权。
func (r FanoutReadyPromotionRequest) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式输出分片身份、目标通知坐标或冻结历史。
// 参数说明: 无。
// 返回：固定类别属性，不读取或改变调度状态。
func (r FanoutReadyPromotionRequest) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
