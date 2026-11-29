package nasaga_runtime

import (
	"context"
	"errors"
	"sync"
	"time"

	"nasa/nabudget"
)

// MaxCapabilitySetMembers 是单副本租约批次的步骤数量上限。
const MaxCapabilitySetMembers = 1024

var (
	ErrCapabilitySet        = errors.New("nasaga: invalid participant capability set")
	ErrCapabilitySetBusy    = errors.New("nasaga: participant capability renewal in progress")
	ErrCapabilitySetStopped = errors.New("nasaga: participant capability admission stopped")
)

type capabilityStepKey struct {
	definition DefinitionKey
	step       string
}

// CapabilitySet 统一管理单个副本多个步骤的执行资格。值副本共享同一份控制状态。
type CapabilitySet struct {
	state *capabilitySetState
}

type capabilitySetState struct {
	client *HTTPClient
	seals  map[capabilityStepKey]string

	mu         sync.Mutex
	members    []HTTPCapability
	readyUntil time.Time
	renewing   bool
	stopped    bool
	stop       chan struct{}
	done       chan struct{}
}

// NewCapabilitySet 业务作用：冻结同一 HTTP 副本的全部步骤，保证整批租约共同控制执行准入。
// 参数说明：
// - client：使用该步骤拥有者身份的固定 Registry 客户端，由应用负责关闭。
// - members：同一副本、origin、基础路径及结果通道的一至 1024 个能力，步骤键必须唯一，同一定义键共享一个 seal。
// 返回：等待首次完整续租的执行门禁；配置或身份冲突时拒绝，不发送网络请求。
func NewCapabilitySet(client *HTTPClient, members []HTTPCapability) (*CapabilitySet, error) {
	if client == nil || client.transport == nil || len(members) == 0 || len(members) > MaxCapabilitySetMembers {
		return nil, ErrCapabilitySet
	}
	first := members[0].document
	seals := make(map[capabilityStepKey]string, len(members))
	definitions := make(map[DefinitionKey]string, len(members))
	for _, capability := range members {
		document := capability.document
		if document.RouteGeneration == 0 || !lowerHex(capability.definitionSeal, 64) ||
			document.Owner != client.transport.signer.producer || document.ReplicaIdentity != first.ReplicaIdentity ||
			document.Endpoint != first.Endpoint || document.EffectiveSagaBasePath != first.EffectiveSagaBasePath ||
			document.ResultContractDigest != first.ResultContractDigest {
			// 来自另一副本或结果通道的租约不能为当前命令入口提供执行授权。
			return nil, ErrCapabilitySet
		}
		key := capabilityStepKey{
			definition: DefinitionKey{
				TenantID: document.Tenant,
				Workflow: document.Workflow,
				Version:  document.DefinitionVersion,
			},
			step: document.Step,
		}
		if seal, exists := definitions[key.definition]; exists && seal != capability.definitionSeal {
			// 同一租户、流程和版本只能对应一个定义，避免把不同制品的步骤拼成同一组执行资格。
			return nil, ErrCapabilitySet
		}
		if _, exists := seals[key]; exists {
			return nil, ErrCapabilitySet
		}
		definitions[key.definition] = capability.definitionSeal
		seals[key] = capability.definitionSeal
	}
	return &CapabilitySet{state: &capabilitySetState{
		client:  client,
		seals:   seals,
		members: append([]HTTPCapability(nil), members...),
		stop:    make(chan struct{}),
		done:    make(chan struct{}),
	}}, nil
}

// Renew 业务作用：串行登记原副本全部能力，仅在完整确认后更新执行准入。
// 参数说明：
// - budget：全批次共用的期限和取消树。
// - traceparent：作为本轮所有能力请求的可选链路上下文。
// 返回：等于最早有效租约的本地截止点。部分失败撤销准入，保留同批已确认的路由代次供续租。
func (s *CapabilitySet) Renew(budget *nabudget.RequestBudget, traceparent string) (deadline time.Time, err error) {
	if s == nil || s.state == nil || budget == nil || traceparent != "" && !validTraceparent(traceparent) {
		return time.Time{}, ErrCapabilitySet
	}
	state := s.state
	state.mu.Lock()
	if state.stopped {
		state.mu.Unlock()
		return time.Time{}, ErrCapabilitySetStopped
	}
	if state.renewing {
		state.mu.Unlock()
		return time.Time{}, ErrCapabilitySetBusy
	}
	state.renewing = true
	state.mu.Unlock()

	complete := false
	defer func() {
		state.mu.Lock()
		defer state.mu.Unlock()
		state.renewing = false
		// 在整批收据和最早期限确认前不发布新资格。退役一旦开始，迟到成功也只能结束原责任。
		switch {
		case state.stopped:
			state.readyUntil = time.Time{}
			deadline = time.Time{}
			err = errors.Join(ErrCapabilitySetStopped, err)
			close(state.done)
		case !complete:
			state.readyUntil = time.Time{}
			deadline = time.Time{}
		case !deadline.After(time.Now()):
			state.readyUntil = time.Time{}
			deadline = time.Time{}
			err = ErrCapabilityReceipt
		default:
			state.readyUntil = deadline
		}
	}()

	for index, member := range state.members {
		// 每个步骤发送前单独取得续租资格，退役不能为后续步骤授予新的副作用。
		select {
		case <-state.stop:
			return time.Time{}, nil
		default:
		}
		lease, err := state.client.RegisterCapability(budget, member, traceparent)
		if err != nil {
			// 单个失败使本副本无法覆盖完整流程步骤，下一轮沿已经确认的代次尝试恢复。
			return time.Time{}, err
		}
		state.members[index] = lease.Descriptor()
		if deadline.IsZero() || lease.readyUntil.Before(deadline) {
			deadline = lease.readyUntil
		}
	}
	if err := budget.Check(); err != nil {
		return time.Time{}, err
	}
	complete = true
	return deadline, nil
}

// ReadyUntil 业务作用：读取完整步骤覆盖的当前最早执行期限。
// 参数说明: 无。
// 返回：仍可执行时返回有限单调截止时间，未完整确认、过期或已停止时返回零值。
func (s *CapabilitySet) ReadyUntil() time.Time {
	if s == nil || s.state == nil {
		return time.Time{}
	}
	s.state.mu.Lock()
	defer s.state.mu.Unlock()
	if !s.state.readyUntil.After(time.Now()) {
		return time.Time{}
	}
	return s.state.readyUntil
}

// Allows 业务作用：在当前租期内核对待执行命令引用的确切定义和步骤。
// 参数说明：
// - key：命令绑定的租户、流程和定义版本。
// - seal：命令引用的完整定义摘要。
// - step：命令要求本副本执行的原步骤。
// 返回：当前整批租约有效且确切步骤已登记时为 true。
func (s *CapabilitySet) Allows(key DefinitionKey, seal, step string) bool {
	if s == nil || s.state == nil || !validDefinitionKey(key) || !lowerHex(seal, 64) || !validStructured(step) {
		return false
	}
	s.state.mu.Lock()
	defer s.state.mu.Unlock()
	// 复验单调时钟与定义 seal 后才能进入业务执行；同名版本的其它定义不能借用租约。
	return s.state.readyUntil.After(time.Now()) && s.state.seals[capabilityStepKey{
		definition: key,
		step:       step,
	}] == seal
}

// StopAdmission 业务作用：永久关闭此副本的新执行资格与后续续租。
// 参数说明: 无。
// 返回：无返回值。已经开始的续租由 Wait 等待实际退出。
func (s *CapabilitySet) StopAdmission() {
	if s == nil || s.state == nil {
		return
	}
	state := s.state
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.stopped {
		return
	}
	// 先撤销本地执行和续租资格，再发布停止事件供正在登记的批次观察。
	state.stopped = true
	state.readyUntil = time.Time{}
	close(state.stop)
	if !state.renewing {
		close(state.done)
	}
}

// Wait 业务作用：等待停止后的实际续租责任退出，供应用在关闭网络资源前使用。
// 参数说明：
// - ctx：等待排干的外部观察期限。
// 返回：门禁已停止且所有在途登记实际结束时成功；等待超时不提前释放原责任。
func (s *CapabilitySet) Wait(ctx context.Context) error {
	if s == nil || s.state == nil || ctx == nil {
		return ErrCapabilitySet
	}
	select {
	case <-s.state.done:
		return nil
	default:
	}
	select {
	case <-s.state.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
