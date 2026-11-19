package job

import (
	"log/slog"
	"sort"
	"strconv"
	"sync"

	"nasa/nalog"
)

type fanoutFinishControl struct {
	mu        sync.Mutex
	stopped   bool
	active    int
	unsettled map[fanoutFinishPendingKey]FanoutFinishPendingDescription
	events    [18]nalog.EventGate
}

type fanoutFinishPendingKey struct {
	fanoutID string
	seq      int64
	epoch    int64
	token    int64
	intent   string
}

type FanoutFinishPendingDescription struct {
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

type FanoutFinishStatus struct {
	Accepting bool
	Active    int
	Unsettled int
}

type FanoutFinishResultDescription struct {
	Code     string
	RedisNow int64
	State    State
}

type FanoutFinishResult struct {
	description FanoutFinishResultDescription
}

// FinishStatus 业务作用：区分已有分片的完成准入、真实在途与独立未知账，停止接收新业务不等于旧调用已经退出。
// 参数说明: 无。
// 返回：同锁值副本；Active包含通过绑定及上下文检查后的容量、关闭拒绝日志，真实退出才减少。空catalog拒绝，完成Unknown永久关闭本实例的新完成，不因其它成功或等待重开。
func (c *FanoutHandlerCatalog) FinishStatus() (FanoutFinishStatus, error) {
	if c == nil || c.state == nil {
		return FanoutFinishStatus{}, ErrFanoutHandlerCatalog
	}
	s := &c.state.finish
	s.mu.Lock()
	defer s.mu.Unlock()
	return FanoutFinishStatus{
		Accepting: !s.stopped,
		Active:    s.active,
		Unsettled: len(s.unsettled),
	}, nil
}

// FinishPending 业务作用：显式交付未确认完成的原assignment、token与结果意图责任，不用接收或领取成功覆盖旧未知。
// 参数说明: 无。
// 返回：按FID、seq、assignmentEpoch、token及意图排序的独立值切片；空catalog拒绝。不含正文，不清账、重放或补齐索引。
func (c *FanoutHandlerCatalog) FinishPending() ([]FanoutFinishPendingDescription, error) {
	if c == nil || c.state == nil {
		return nil, ErrFanoutHandlerCatalog
	}
	s := &c.state.finish
	s.mu.Lock()
	values := make([]FanoutFinishPendingDescription, 0, len(s.unsettled))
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
		if a.AttemptToken != b.AttemptToken {
			return a.AttemptToken < b.AttemptToken
		}
		return a.RequestIntentDigest < b.RequestIntentDigest
	})
	return values, nil
}

// parseFanoutFinishReply 业务作用：整体解释原三字段完成回复，只有与本次业务结果相容的完整状态才可交付。
// 参数说明：
// - raw：同次真实命令回复，不执行任意动态对象方法。
// - request：本次原结果及重试上限，用于限制可交付的下一状态。
// 返回：完整OK或封闭单字段确定拒绝；畸形、未知、非规范时刻或结果关系矛盾整体Unknown，不交付部分事实。
func parseFanoutFinishReply(raw any, request FanoutFinishRequestDescription) (*FanoutFinishResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 3 {
		return nil, ErrFanoutFinishUnknown
	}
	code, ok := fields[0].(string)
	if !ok || len(code) > 32 {
		return nil, ErrFanoutFinishUnknown
	}
	if code != "OK" {
		if len(fields) != 1 {
			return nil, ErrFanoutFinishUnknown
		}
		switch code {
		case "STATE_MISMATCH", "STALE_OWNER", "STALE_ASSIGNMENT", "LEASE_EXPIRED", "IDENTITY_MISMATCH", "STORAGE_MISMATCH", "CLOCK_MISMATCH", "LIMIT", "FENCING_REGRESSION", "RETENTION_LIMIT", "DEADLINE_EXPIRED", "COUNT_MISMATCH", "INCOMPLETE", "INTENT_MISMATCH", "INDEX_MISMATCH":
			return &FanoutFinishResult{description: FanoutFinishResultDescription{Code: code}}, ErrFanoutFinishRejected
		default:
			return nil, ErrFanoutFinishUnknown
		}
	}
	if len(fields) != 3 {
		return nil, ErrFanoutFinishUnknown
	}
	stateText, ok := fields[1].(string)
	if !ok || len(stateText) > 32 {
		return nil, ErrFanoutFinishUnknown
	}
	state, err := ParseState(stateText)
	if err != nil {
		return nil, ErrFanoutFinishUnknown
	}
	expected := StateFailed
	switch request.ResultCode {
	case ResultSuccess:
		expected = StateSucceeded
	case ResultRetry:
		expected = StateDead
		if request.Attempt < request.MaxAttempts {
			expected = StateReceived
		}
	case ResultCancelled:
		expected = StateCancelled
	case ResultFailPermanent, ResultTimeout:
	default:
		return nil, ErrFanoutFinishUnknown
	}
	// 桶取消保护可以将任何业务结果收敛为CANCELLED，其它状态不能偏离冻结结果与重试上限。
	if state != expected && state != StateCancelled {
		return nil, ErrFanoutFinishUnknown
	}
	nowText, ok := fields[2].(string)
	if !ok || len(nowText) == 0 || len(nowText) > 16 {
		return nil, ErrFanoutFinishUnknown
	}
	now, err := runRecordInteger(nowText)
	if err != nil || now <= 0 || strconv.FormatInt(now, 10) != nowText {
		return nil, ErrFanoutFinishUnknown
	}
	return &FanoutFinishResult{description: FanoutFinishResultDescription{
		Code:     code,
		State:    state,
		RedisNow: now,
	}}, nil
}

// Description 业务作用：显式交付已确认的分片下一状态与权威时刻，不把完成回执当作普通根已经聚合。
// 参数说明: 无。
// 返回：完整值副本；空结果拒绝，单字段拒绝仅含Code，OK不证明Handler、子任务或defer已经真实退出。
func (r *FanoutFinishResult) Description() (FanoutFinishResultDescription, error) {
	if r == nil || r.description.Code == "" {
		return FanoutFinishResultDescription{}, ErrFanoutFinishUnknown
	}
	return r.description, nil
}

// String 业务作用：默认格式化保持完成与取消事实私有。
// 参数说明: 无。
// 返回：固定持久完成事实类别摘要。
func (r FanoutFinishResult) String() string {
	return "job.FanoutFinishResult"
}

// GoString 业务作用：详细格式化不隐式展开结果状态或权威时刻。
// 参数说明: 无。
// 返回：固定类别，不读取远端或延长窗口。
func (r FanoutFinishResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不自动披露完成事实和时刻。
// 参数说明: 无。
// 返回：固定字符串属性。
func (r FanoutFinishResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
