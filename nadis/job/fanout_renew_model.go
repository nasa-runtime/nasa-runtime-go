package job

import (
	"log/slog"
	"sort"
	"strconv"
	"sync"

	"nasa/nalog"
)

type fanoutRenewControl struct {
	mu        sync.Mutex
	stopped   bool
	active    int
	unsettled map[fanoutRenewPendingKey]FanoutRenewPendingDescription
	events    [16]nalog.EventGate
}

type fanoutRenewPendingKey struct {
	fanoutID string
	seq      int64
	epoch    int64
	token    int64
}

type FanoutRenewPendingDescription struct {
	FanoutID            string
	RootRunID           string
	SnapshotID          string
	Seq                 int64
	AssignmentEpoch     int64
	Attempt             int32
	AttemptToken        int64
	WorkerName          string
	RequestIntentDigest string
}

type FanoutRenewStatus struct {
	Accepting bool
	Active    int
	Unsettled int
}

type FanoutRenewResultDescription struct {
	Code                  string
	RedisNow              int64
	LeaseUntil            int64
	CancellationRequested bool
}

type FanoutRenewResult struct {
	description FanoutRenewResultDescription
}

// RenewStatus 业务作用：区分已有分片的续租准入、真实在途与独立未知账，停止接收新业务不等于旧调用已经退出。
// 参数说明: 无。
// 返回：同锁值副本；空catalog拒绝，续租Unknown永久关闭本实例的新续租，不因其它成功或等待重开。
func (c *FanoutHandlerCatalog) RenewStatus() (FanoutRenewStatus, error) {
	if c == nil || c.state == nil {
		return FanoutRenewStatus{}, ErrFanoutHandlerCatalog
	}
	s := &c.state.renew
	s.mu.Lock()
	defer s.mu.Unlock()
	return FanoutRenewStatus{
		Accepting: !s.stopped,
		Active:    s.active,
		Unsettled: len(s.unsettled),
	}, nil
}

// RenewPending 业务作用：显式交付未确认续租的原assignment与token责任，不用接收或领取成功覆盖旧未知。
// 参数说明: 无。
// 返回：按FID、seq、assignmentEpoch、token排序的独立值切片；空catalog拒绝。不含正文，不清账、重放或补齐索引。
func (c *FanoutHandlerCatalog) RenewPending() ([]FanoutRenewPendingDescription, error) {
	if c == nil || c.state == nil {
		return nil, ErrFanoutHandlerCatalog
	}
	s := &c.state.renew
	s.mu.Lock()
	values := make([]FanoutRenewPendingDescription, 0, len(s.unsettled))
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
		return a.AttemptToken < b.AttemptToken
	})
	return values, nil
}

// parseFanoutRenewReply 业务作用：整体解释原四字段续租合同，畸形、非规范数值或不一致租期不能变成成功事实。
// 参数说明：
// - raw：同次真实脚本完整回复，不执行任意对象方法。
// - leaseMillis：原私有请求冻结的正租期。
// 返回：完整OK或封闭单字段拒绝；其余整体Unknown，不提供部分租约或本地持权窗口。
func parseFanoutRenewReply(raw any, leaseMillis int64) (*FanoutRenewResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 4 {
		return nil, ErrFanoutRenewUnknown
	}
	code, ok := fields[0].(string)
	if !ok || len(code) > 32 {
		return nil, ErrFanoutRenewUnknown
	}
	if code != "OK" {
		if len(fields) != 1 {
			return nil, ErrFanoutRenewUnknown
		}
		switch code {
		case "STATE_MISMATCH", "STALE_OWNER", "LEASE_EXPIRED", "IDENTITY_MISMATCH", "STORAGE_MISMATCH", "CLOCK_MISMATCH", "LIMIT", "FENCING_REGRESSION", "RETENTION_LIMIT", "DEADLINE_EXPIRED":
			return &FanoutRenewResult{
				description: FanoutRenewResultDescription{Code: code},
			}, ErrFanoutRenewRejected
		default:
			return nil, ErrFanoutRenewUnknown
		}
	}
	if len(fields) != 4 {
		return nil, ErrFanoutRenewUnknown
	}
	var values [2]int64
	for i := range values {
		text, ok := fields[i+1].(string)
		if !ok || len(text) == 0 || len(text) > 16 {
			return nil, ErrFanoutRenewUnknown
		}
		value, err := runRecordInteger(text)
		if err != nil || value <= 0 || strconv.FormatInt(value, 10) != text {
			return nil, ErrFanoutRenewUnknown
		}
		values[i] = value
	}
	if leaseMillis <= 0 || leaseMillis > MaxPersistentInteger-values[0] || values[1] != values[0]+leaseMillis {
		return nil, ErrFanoutRenewUnknown
	}
	cancel, ok := fields[3].(string)
	if !ok || len(cancel) > 16 {
		return nil, ErrFanoutRenewUnknown
	}
	if cancel != "" {
		value, err := runRecordInteger(cancel)
		if err != nil || strconv.FormatInt(value, 10) != cancel {
			return nil, ErrFanoutRenewUnknown
		}
	}
	return &FanoutRenewResult{
		description: FanoutRenewResultDescription{
			Code:                  code,
			RedisNow:              values[0],
			LeaseUntil:            values[1],
			CancellationRequested: cancel != "",
		},
	}, nil
}

// Description 业务作用：显式交付已确认的新持久截止与取消信号，不把回执转成新的本地执行窗口。
// 参数说明: 无。
// 返回：完整值副本；空结果拒绝，单字段拒绝仅含Code，OK仍须由原owner单独裁决本地持续执行权。
func (r *FanoutRenewResult) Description() (FanoutRenewResultDescription, error) {
	if r == nil || r.description.Code == "" {
		return FanoutRenewResultDescription{}, ErrFanoutRenewUnknown
	}
	return r.description, nil
}

// String 业务作用：默认格式化保持续租与取消事实私有。
// 参数说明: 无。
// 返回：固定持久续租事实类别摘要。
func (r FanoutRenewResult) String() string {
	return "job.FanoutRenewResult"
}

// GoString 业务作用：详细格式化不隐式展开租约时刻或取消标志。
// 参数说明: 无。
// 返回：固定类别，不读取远端或延长窗口。
func (r FanoutRenewResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不自动披露续租事实和时刻。
// 参数说明: 无。
// 返回：固定字符串属性。
func (r FanoutRenewResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
