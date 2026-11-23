package job

import "log/slog"

type FanoutDueEntry struct {
	FanoutID string
	Seq      int64
	DueAt    int64
}

type FanoutDueIndex struct {
	HasNext   bool
	NextDueAt int64
	Entries   []FanoutDueEntry
}

type FanoutDueRootEntry struct {
	FanoutID string
	DueAt    int64
}

type FanoutDueRootIndex struct {
	HasNext   bool
	NextDueAt int64
	Entries   []FanoutDueRootEntry
}

type FanoutDueDescription struct {
	Qualifier string
	Namespace string
	Bucket    uint32
	RedisNow  int64
	RootCount int64
	Receipts  FanoutDueIndex
	Ready     FanoutDueIndex
	Leases    FanoutDueIndex
	GC        FanoutDueRootIndex
}

type FanoutDueSnapshot struct {
	layout      *layoutState
	description *FanoutDueDescription
}

type FanoutWatchDueDescription struct {
	Qualifier string
	Namespace string
	Bucket    uint32
	RedisNow  int64
	RootCount int64
	Roots     FanoutDueRootIndex
}

type FanoutWatchDueSnapshot struct {
	layout      *layoutState
	description *FanoutWatchDueDescription
}

// Description 业务作用：交付原时刻及四组候选的独立副本，避免调用方改写已经完整核对的扫描事实。
// 参数说明: 无。
// 返回：四切片分别复制的有界描述；空或反序列化句柄拒绝，不重读索引或取得执行权。
func (s *FanoutDueSnapshot) Description() (FanoutDueDescription, error) {
	if s == nil || s.description == nil {
		return FanoutDueDescription{}, ErrFanoutDueScanRecord
	}
	v := *s.description
	v.Receipts.Entries = append([]FanoutDueEntry(nil), v.Receipts.Entries...)
	v.Ready.Entries = append([]FanoutDueEntry(nil), v.Ready.Entries...)
	v.Leases.Entries = append([]FanoutDueEntry(nil), v.Leases.Entries...)
	v.GC.Entries = append([]FanoutDueRootEntry(nil), v.GC.Entries...)
	return v, nil
}

// String 业务作用：默认格式化不披露桶、原时间或持久恢复候选。
// 参数说明: 无。
// 返回：固定快照类别，不取得任何业务权威。
func (s FanoutDueSnapshot) String() string {
	return "job.FanoutDueSnapshot"
}

// GoString 业务作用：详细格式化仍保持四组扫描坐标不透明。
// 参数说明: 无。
// 返回：固定类别，不展开候选或读取当前数据。
func (s FanoutDueSnapshot) GoString() string {
	return s.String()
}

// LogValue 业务作用：结构日志不隐式泄漏索引成员、来源或租约时刻。
// 参数说明: 无。
// 返回：固定字符串属性，不触发扫描或状态推进。
func (s FanoutDueSnapshot) LogValue() slog.Value {
	return slog.StringValue(s.String())
}

// Description 业务作用：向协调器交付根看门狗候选及其原观察时刻，同时保持快照内的成员独立。
// 参数说明: 无。
// 返回：根索引与候选的独立副本；空或未初始化句柄返回记录错误，不访问当前根状态或取得推进权。
func (s *FanoutWatchDueSnapshot) Description() (FanoutWatchDueDescription, error) {
	if s == nil || s.description == nil {
		return FanoutWatchDueDescription{}, ErrFanoutDueScanRecord
	}
	v := *s.description
	v.Roots.Entries = append([]FanoutDueRootEntry(nil), v.Roots.Entries...)
	return v, nil
}

// String 业务作用：默认格式化时隐藏根身份、索引期限及来源信息。
// 参数说明: 无。
// 返回：固定快照类别，不访问持久根或暴露候选。
func (s FanoutWatchDueSnapshot) String() string {
	return "job.FanoutWatchDueSnapshot"
}

// GoString 业务作用：详细格式化也只标识根看门狗快照类别。
// 参数说明: 无。
// 返回：固定类别，保持候选和时刻不透明。
func (s FanoutWatchDueSnapshot) GoString() string {
	return s.String()
}

// LogValue 业务作用：使结构日志只记录固定类别，不带原桶与根候选的持久坐标。
// 参数说明: 无。
// 返回：固定字符串属性，不读取或更改索引。
func (s FanoutWatchDueSnapshot) LogValue() slog.Value {
	return slog.StringValue(s.String())
}
