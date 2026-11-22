package job

import "log/slog"

type FanoutReceiptRetryRequestDescription struct {
	Qualifier            string
	Namespace            string
	Bucket               uint32
	ProtocolVersion      int32
	FanoutID             string
	RootRunID            string
	RootAttempt          int32
	RootJobName          string
	RootScheduleShard    uint32
	SnapshotID           string
	Seq                  int64
	ShardTotal           int32
	ExecutionKey         string
	WorkerName           string
	ContractRevision     int64
	SchemaID             string
	WireCodec            WireCodec
	TargetNodeIdentity   string
	TargetStartupID      string
	AssignmentEpoch      int64
	AssignmentCount      int32
	InboxMessageID       string
	ReceiptRetryCount    int32
	ReceiptDeadlineAt    int64
	ReceiptMaxRetries    int32
	ReceiptTimeoutMillis int64
	FailurePolicy        FanoutFailurePolicy
	Keys                 [3]string
	Arguments            [8]string
	IntentDigest         string
}

type FanoutReceiptRetryRequest struct {
	state *fanoutReceiptRetryRequestState
}

// Description 业务作用：显式交付原根策略与目标通知坐标的独立值，不把冻结材料解释为当前发送许可。
// 参数说明: 无。
// 返回：固定数组按值复制的有界描述；空或反序列化句柄拒绝，不查询持久状态或包含业务正文。
func (r *FanoutReceiptRetryRequest) Description() (FanoutReceiptRetryRequestDescription, error) {
	if r == nil || r.state == nil {
		return FanoutReceiptRetryRequestDescription{}, ErrFanoutReceiptRetryRequest
	}
	return r.state.description, nil
}

// String 业务作用：默认格式化隐藏原根、目标、消息与重发意图。
// 参数说明: 无。
// 返回：固定请求类别，不执行通知或暴露定位材料。
func (r FanoutReceiptRetryRequest) String() string {
	return "job.FanoutReceiptRetryRequest"
}

// GoString 业务作用：详细格式化仍不展开回执请求的私有寻址与策略。
// 参数说明: 无。
// 返回：固定类别，不读取或改写持久状态。
func (r FanoutReceiptRetryRequest) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式披露目标通知坐标、当前消息或来源。
// 参数说明: 无。
// 返回：固定类别属性，不发送通知或查询原记录。
func (r FanoutReceiptRetryRequest) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
