package job

import (
	"log/slog"
	"sort"
	"strconv"
	"sync"

	"nasa/nalog"
)

type fanoutCapacityDeferControl struct {
	mu        sync.Mutex
	stopped   bool
	active    int
	unsettled map[fanoutCapacityDeferPendingKey]FanoutCapacityDeferPendingDescription
	events    [16]nalog.EventGate
}

type fanoutCapacityDeferPendingKey struct {
	fanoutID string
	seq      int64
	epoch    int64
	attempt  int32
	token    string
	intent   string
}

type FanoutCapacityDeferPendingDescription struct {
	FanoutID            string
	RootRunID           string
	SnapshotID          string
	Seq                 int64
	AssignmentEpoch     int64
	Attempt             int32
	AttemptToken        string
	WorkerName          string
	RequestIntentDigest string
}

type FanoutCapacityDeferStatus struct {
	Accepting bool
	Active    int
	Unsettled int
}

type FanoutCapacityDeferResultDescription struct {
	Code            string
	NextVisibleAt   int64
	FirstDeferredAt int64
	ElapsedMillis   int64
}

type FanoutCapacityDeferResult struct {
	description FanoutCapacityDeferResultDescription
}

// CapacityDeferStatus 业务作用：交付容量延后域的真实在途及独立未决，同时反映共同接收和节点保护门禁。
// 参数说明: 无。
// 返回：同锁独立值副本，Active覆盖有效调用至日志真实退出；空catalog拒绝，停止或Unknown不会因观察与其它成功重新开放。
func (c *FanoutHandlerCatalog) CapacityDeferStatus() (FanoutCapacityDeferStatus, error) {
	if c == nil || c.state == nil {
		return FanoutCapacityDeferStatus{}, ErrFanoutHandlerCatalog
	}
	common, control := &c.state.accept, &c.state.capacity
	common.mu.Lock()
	control.mu.Lock()
	value := FanoutCapacityDeferStatus{
		Accepting: !common.stopped && !control.stopped && !c.state.registry.admission.closed(),
		Active:    control.active,
		Unsettled: len(control.unsettled),
	}
	control.mu.Unlock()
	common.mu.Unlock()
	return value, nil
}

// CapacityDeferPending 业务作用：显式交付未确认容量写入的原assignment、执行历史及意图，不把其它阶段成功当作结局。
// 参数说明: 无。
// 返回：按FID、seq、epoch、attempt、token及意图排序的独立值切片，不含正文、不清账或重放；空catalog拒绝。
func (c *FanoutHandlerCatalog) CapacityDeferPending() ([]FanoutCapacityDeferPendingDescription, error) {
	if c == nil || c.state == nil {
		return nil, ErrFanoutHandlerCatalog
	}
	s := &c.state.capacity
	s.mu.Lock()
	values := make([]FanoutCapacityDeferPendingDescription, 0, len(s.unsettled))
	for _, value := range s.unsettled {
		values = append(values, value)
	}
	s.mu.Unlock()
	sort.Slice(values, func(i, j int) bool {
		a, b := values[i], values[j]
		if a.FanoutID != b.FanoutID {
			return a.FanoutID < b.FanoutID
		}
		if a.Seq != b.Seq {
			return a.Seq < b.Seq
		}
		if a.AssignmentEpoch != b.AssignmentEpoch {
			return a.AssignmentEpoch < b.AssignmentEpoch
		}
		if a.Attempt != b.Attempt {
			return a.Attempt < b.Attempt
		}
		if a.AttemptToken != b.AttemptToken {
			left, _ := runRecordInteger(a.AttemptToken)
			right, _ := runRecordInteger(b.AttemptToken)
			return left < right
		}
		return a.RequestIntentDigest < b.RequestIntentDigest
	})
	return values, nil
}

// parseFanoutCapacityDeferReply 业务作用：整体解释原容量协议的成功和封闭拒绝，不让部分时刻或动态对象变成持久事实。
// 参数说明：
// - raw：同次真实命令的原回复，不调用任意格式化方法。
// - config：原完整配置，限制延后时刻和容量超窗证据的共同整数关系。
// 返回：完整DEFERRED、CAPACITY_EXHAUSTED或仅Code的确定拒绝；畸形、未知及时刻矛盾整体Unknown，不交付部分事实。
func parseFanoutCapacityDeferReply(raw any, config RuntimeConfig) (*FanoutCapacityDeferResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 3 {
		return nil, ErrFanoutCapacityDeferUnknown
	}
	code, ok := fields[0].(string)
	if !ok || len(code) > 32 {
		return nil, ErrFanoutCapacityDeferUnknown
	}
	value := FanoutCapacityDeferResultDescription{Code: code}
	if code != "DEFERRED" && code != "CAPACITY_EXHAUSTED" {
		if len(fields) != 1 {
			return nil, ErrFanoutCapacityDeferUnknown
		}
		switch code {
		case "STALE", "STALE_ASSIGNMENT", "IDENTITY_MISMATCH", "STORAGE_MISMATCH", "CLOCK_MISMATCH", "LIMIT", "FENCING_REGRESSION", "RETENTION_LIMIT", "DEADLINE_EXPIRED", "INCOMPLETE", "INTENT_MISMATCH", "INDEX_MISMATCH":
			return &FanoutCapacityDeferResult{description: value}, ErrFanoutCapacityDeferRejected
		default:
			return nil, ErrFanoutCapacityDeferUnknown
		}
	}
	want := 2
	if code == "CAPACITY_EXHAUSTED" {
		want = 3
	}
	if len(fields) != want {
		return nil, ErrFanoutCapacityDeferUnknown
	}
	numbers := [2]int64{}
	for index, field := range fields[1:] {
		text, ok := field.(string)
		if !ok || len(text) == 0 || len(text) > 16 {
			return nil, ErrFanoutCapacityDeferUnknown
		}
		number, err := runRecordInteger(text)
		if err != nil || number <= 0 || strconv.FormatInt(number, 10) != text {
			return nil, ErrFanoutCapacityDeferUnknown
		}
		numbers[index] = number
	}
	if code == "DEFERRED" {
		if numbers[0] <= config.MinScanIntervalMillis {
			return nil, ErrFanoutCapacityDeferUnknown
		}
		value.NextVisibleAt = numbers[0]
	} else {
		if numbers[1] < config.FanoutCapacityWaitMillis || numbers[0] > MaxPersistentInteger-numbers[1] {
			return nil, ErrFanoutCapacityDeferUnknown
		}
		value.FirstDeferredAt, value.ElapsedMillis = numbers[0], numbers[1]
	}
	return &FanoutCapacityDeferResult{description: value}, nil
}

// Description 业务作用：显式交付已确认的容量延后或超窗证据，避免把响应当作执行槽或路由授权。
// 参数说明: 无。
// 返回：独立值副本，确定拒绝仅含Code；空结果拒绝，不证明Handler已经开始、普通根完成或执行容量已经释放。
func (r *FanoutCapacityDeferResult) Description() (FanoutCapacityDeferResultDescription, error) {
	if r == nil || r.description.Code == "" {
		return FanoutCapacityDeferResultDescription{}, ErrFanoutCapacityDeferRequest
	}
	return r.description, nil
}

// String 业务作用：默认格式化不展开容量时刻或原分片控制。
// 参数说明: 无。
// 返回：固定结果类别，不读持久状态。
func (r FanoutCapacityDeferResult) String() string {
	return "job.FanoutCapacityDeferResult"
}

// GoString 业务作用：详细格式化仍保持容量事实不透明。
// 参数说明: 无。
// 返回：固定类别摘要。
func (r FanoutCapacityDeferResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式输出容量历史或可关联的控制坐标。
// 参数说明: 无。
// 返回：固定字符串属性，不访问Redis或授予执行权。
func (r FanoutCapacityDeferResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
