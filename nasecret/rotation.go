package nasecret

import (
	"context"
	"errors"
	"log/slog"
	"reflect"
	"strings"
	"sync"
)

const (
	// MaxRotationParticipants 限制一个协调器的固定消费者集合。
	MaxRotationParticipants = 256
	// MaxRotationMetadataBytes 限制参与者ID及全部依赖ID的累计原文，同一依赖在不同参与者中重复计费。
	MaxRotationMetadataBytes = 1 << 20
)

var (
	ErrRotationInvalid    = errors.New("nasecret: invalid secret rotation")
	ErrRotationCapacity   = errors.New("nasecret: secret rotation capacity exceeded")
	ErrRotationBusy       = errors.New("nasecret: secret rotation still in progress")
	ErrRotationStopped    = errors.New("nasecret: secret rotation admission stopped")
	ErrRotationGeneration = errors.New("nasecret: secret generation must increase")
	ErrRotationPrepare    = errors.New("nasecret: secret participant preparation failed")
	ErrRotationAbnormal   = errors.New("nasecret: secret rotation did not complete normally")
)

// PreparedSecretRotation 表示已完成所有可失败工作的候选消费者；返回后由协调器接管且只调用一次Commit或Abort。
type PreparedSecretRotation interface {
	// Commit 业务作用：同步发布已准备好的内存状态，不执行解析、网络、磁盘、等待排干或可失败工作。
	// 参数说明: 无。
	// 返回：正常返回证明该消费者已发布；panic或Goexit使本项结果不确定，协调器不重试、不对本项调用Abort。
	Commit()
	// Abort 业务作用：放弃尚未进入Commit的候选，仅执行本地、非阻塞且不会失败的资源撤下。
	// 参数说明: 无。
	// 返回：正常返回证明候选不再需要回收；不得补偿已提交资源，异常后该项责任仍由参与者保留。
	Abort()
}

// SecretRotationParticipant 声明固定消费者与确切材料依赖；同一个可变消费者不得交给多个并发协调器。
type SecretRotationParticipant struct {
	// ID 沿材料ID的1至128字节ASCII层级规则，仅作固定身份，同一协调器不得重复。
	ID string `json:"-"`
	// Secrets 是最多1024个确切材料ID，无重复；空列表不参与轮换，所有ID仍计入构造预算。
	Secrets []string `json:"-"`
	// Prepare 接收借用的完整候选与独立的全量变化ID列表，不得发布当前运行态或销毁材料。
	// 非nil结果即移交责任，包括同时返回错误；异常退出前未交付的资源由回调自行清理或保留。
	Prepare func(context.Context, *SecretSnapshot, []string) (PreparedSecretRotation, error) `json:"-"`
}

// SecretRotationReport 描述同一批次的实际动作数量，不包含材料ID、内容或原始回调错误。
type SecretRotationReport struct {
	PreviousGeneration  uint64
	CandidateGeneration uint64
	Changed             int
	Prepared            int
	Committed           int
	Aborted             int
	// Uncertain 统计异常退出的Prepare、已进入Commit或Abort调用，不表示远端副作用一定发生。
	Uncertain int
	// Published 表示所有Commit正常返回且当前材料句柄已推进；日志异常不会撤销这一事实。
	Published bool
}

// SecretRotatorState 是本实例的安全状态；Failed时消费者可能部分变化，Current只代表最后完整提交的材料。
type SecretRotatorState struct {
	Generation    uint64
	Participants  int
	InFlight      bool
	Committing    bool
	StopRequested bool
	Failed        bool
	Last          SecretRotationReport
}

// SecretRotator 串行执行固定参与者批次；材料和已提交消费者仍由宿主拥有，不自动销毁旧代或关闭资源。
// 宿主须保持当前、候选及仍被旧请求使用的快照存活；同一业务请求固定自己的材料与消费者代际。
type SecretRotator struct {
	state *secretRotatorState
}

type secretRotatorState struct {
	mu           sync.Mutex
	current      SecretSnapshot
	participants []SecretRotationParticipant
	active       bool
	committing   bool
	stopped      bool
	failed       bool
	cancel       context.CancelFunc
	done         chan struct{}
	last         SecretRotationReport
}

// NewSecretRotator 业务作用：冻结参与者身份、材料依赖与完整初始材料，防止轮换候选改变消费者集合。
// 参数说明：
// - ctx：构造预检、复制及交付前的取消与期限，不执行消费者回调。
// - initial：有效的正代号材料，捕获句柄身份而不复制正文或取得Destroy权。
// - participants：最多256项，每项最多1024个依赖，全部ID累计最多1MiB；调用期间保持列表稳定。
// 返回：无后台任务的协调器；任何非法、重复、超额或失效输入整批拒绝，不准备或发布资源。
func NewSecretRotator(ctx context.Context, initial *SecretSnapshot, participants []SecretRotationParticipant) (result *SecretRotator, err error) {
	defer func() {
		observeSecretRotation(0, result != nil && err == nil, err, SecretRotationReport{})
	}()
	if ctx == nil || initial == nil {
		return nil, ErrRotationInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	frozen := *initial
	if state := frozen.Snapshot(); state.Destroyed || state.Generation == 0 {
		return nil, ErrRotationInvalid
	}
	if len(participants) > MaxRotationParticipants {
		return nil, ErrRotationCapacity
	}
	remaining := MaxRotationMetadataBytes
	seen := make(map[string]struct{}, len(participants))
	entries := make([]SecretRotationParticipant, 0, len(participants))
	for _, participant := range participants {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if len(participant.Secrets) > MaxSnapshotEntries || len(participant.ID) > remaining {
			return nil, ErrRotationCapacity
		}
		remaining -= len(participant.ID)
		if !validSecretID(participant.ID) || participant.Prepare == nil {
			return nil, ErrRotationInvalid
		}
		if _, duplicate := seen[participant.ID]; duplicate {
			return nil, ErrRotationInvalid
		}
		entry := SecretRotationParticipant{
			ID:      strings.Clone(participant.ID),
			Secrets: make([]string, 0, len(participant.Secrets)),
			Prepare: participant.Prepare,
		}
		seen[entry.ID] = struct{}{}
		ids := make(map[string]struct{}, len(participant.Secrets))
		for _, id := range participant.Secrets {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if len(id) > remaining {
				return nil, ErrRotationCapacity
			}
			remaining -= len(id)
			if !validSecretID(id) {
				return nil, ErrRotationInvalid
			}
			if _, duplicate := ids[id]; duplicate {
				return nil, ErrRotationInvalid
			}
			copied := strings.Clone(id)
			ids[copied] = struct{}{}
			entry.Secrets = append(entry.Secrets, copied)
		}
		entries = append(entries, entry)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if frozen.Snapshot().Destroyed {
		return nil, ErrRotationInvalid
	}
	return &SecretRotator{state: &secretRotatorState{
		current:      frozen,
		participants: entries,
	}}, nil
}

// Current 业务作用：取得最后一次全批提交后固定的材料句柄，避免宿主变量替换改变该次读取身份。
// 参数说明: 无。
// 返回：借用句柄副本，nil或零值返回nil；不授予额外销毁权，Failed时不能据此断言所有消费者仍与它一致。
func (r *SecretRotator) Current() *SecretSnapshot {
	if r == nil || r.state == nil {
		return nil
	}
	r.state.mu.Lock()
	defer r.state.mu.Unlock()
	current := r.state.current
	return &current
}

// Snapshot 业务作用：不等待回调或日志地观察材料代号、唯一轮换责任及保护状态。
// 参数说明: 无。
// 返回：独立非敏感状态；Published和Last保持实际事实，InFlight还包含最终日志。
func (r *SecretRotator) Snapshot() SecretRotatorState {
	if r == nil || r.state == nil {
		return SecretRotatorState{StopRequested: true}
	}
	s := r.state
	s.mu.Lock()
	defer s.mu.Unlock()
	return SecretRotatorState{
		Generation:    s.current.Snapshot().Generation,
		Participants:  len(s.participants),
		InFlight:      s.active,
		Committing:    s.committing,
		StopRequested: s.stopped,
		Failed:        s.failed,
		Last:          s.last,
	}
}

// StopAdmission 业务作用：永久停止新轮换并请求正在准备的调用取消，已经进入同步提交的批次仍须完整结束。
// 参数说明: 无。
// 返回：不执行日志、不等待回调，不销毁材料或消费者；由Wait观察真实排干。
func (r *SecretRotator) StopAdmission() {
	if r == nil || r.state == nil {
		return
	}
	s := r.state
	s.mu.Lock()
	s.stopped = true
	cancel := s.cancel
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// Wait 业务作用：等待当前轮换及全部放弃和终态日志真正结束，不把调用方超时当作回调已退出。
// 参数说明：
// - ctx：本次等待预算；稳定排干须先StopAdmission，未停止时空闲之后仍可开始新轮换。
// 返回：真实空闲正常结束为nil，异常保护返回固定错误，等待取消保持context身份；不释放仍被使用的依赖。
func (r *SecretRotator) Wait(ctx context.Context) (err error) {
	normal := false
	defer func() {
		observeSecretRotation(2, normal && err == nil, err, SecretRotationReport{})
	}()
	if ctx == nil || r == nil || r.state == nil {
		normal = true
		return ErrRotationInvalid
	}
	s := r.state
	for {
		s.mu.Lock()
		active, failed, done := s.active, s.failed, s.done
		s.mu.Unlock()
		if !active {
			normal = true
			if failed {
				return ErrRotationAbnormal
			}
			return nil
		}
		select {
		case <-done:
			continue
		case <-ctx.Done():
			s.mu.Lock()
			active = s.active
			s.mu.Unlock()
			if !active {
				continue
			}
			normal = true
			return ctx.Err()
		}
	}
}

// validRotationChange 业务作用：拒绝带类型的空候选，避免把未取得的回收责任当作已准备消费者。
// 参数说明：
// - change：参与者正常返回的候选接口。
// 返回：接口及可空底层值均非nil时为true，不调用宿主方法。
func validRotationChange(change PreparedSecretRotation) bool {
	if change == nil {
		return false
	}
	value := reflect.ValueOf(change)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return !value.IsNil()
	}
	return true
}

// String 业务作用：隐藏参与者身份、依赖列表及回调内部对象。
// 参数说明: 无。
// 返回：固定类型名称。
func (p SecretRotationParticipant) String() string {
	return "nasecret.SecretRotationParticipant"
}

// GoString 业务作用：保持详细格式化中的材料依赖保护。
// 参数说明: 无。
// 返回：固定类型名称。
func (p SecretRotationParticipant) GoString() string {
	return p.String()
}

// LogValue 业务作用：阻止结构化日志遍历回调与依赖ID。
// 参数说明: 无。
// 返回：固定类型文本。
func (p SecretRotationParticipant) LogValue() slog.Value {
	return slog.StringValue(p.String())
}

// String 业务作用：隐藏协调器内的材料及固定参与者。
// 参数说明: 无。
// 返回：固定类型名称。
func (r SecretRotator) String() string {
	return "nasecret.SecretRotator"
}

// GoString 业务作用：保持详细格式化中的材料保护。
// 参数说明: 无。
// 返回：固定类型名称。
func (r SecretRotator) GoString() string {
	return r.String()
}

// LogValue 业务作用：阻止结构化日志展开协调器私有材料和回调。
// 参数说明: 无。
// 返回：固定类型文本。
func (r SecretRotator) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
