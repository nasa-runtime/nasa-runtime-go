package naauthz

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"time"
)

const (
	MaxObjectExecutions = 1024
	MaxObjectTimeout    = 365 * 24 * time.Hour
)

var (
	ErrObjectInvalid        = errors.New("naauthz: invalid object authorization declaration")
	ErrObjectDenied         = errors.New("naauthz: object access denied")
	ErrObjectUnavailable    = errors.New("naauthz: object authorizer unavailable")
	ErrObjectProviderFailed = errors.New("naauthz: object authorizer failed")
	ErrObjectTimedOut       = errors.New("naauthz: object authorization timed out")
	ErrObjectCapacity       = errors.New("naauthz: object authorizer capacity exhausted")
	ErrObjectClosed         = errors.New("naauthz: object authorizer admission closed")
	ErrObjectClose          = errors.New("naauthz: object authorizer close observation failed")
)

type ObjectDecision uint8

const (
	ObjectPermit ObjectDecision = iota + 1
	ObjectDeny
)

// ObjectAuthorizer 由宿主提供对象owner或ACL裁决；实现应遵守取消，不记录主体、对象或内部错误正文。
type ObjectAuthorizer interface {
	// AuthorizeObject 业务作用：根据同请求冻结材料执行实际对象授权，只有明确Permit可以放行。
	// 参数说明：
	// - ctx：本次调用的取消与截止预算，实现应及时停止并完成自身清理。
	// - request：原已验证主体、动作、对象与原路由策略代次。
	// 返回：明确Permit或Deny；错误、零值或未知裁决一律封闭，provider不得借此执行业务变更。
	AuthorizeObject(ctx context.Context, request ObjectAuthorizationRequest) (ObjectDecision, error)
}

type ObjectAuthorizationConfig struct {
	Provider    ObjectAuthorizer
	Timeout     time.Duration
	MaxInFlight int
}

// ObjectAuthorizationOwner 为一个固定provider限制实际并发，不拥有借用provider本身的关闭权。
type ObjectAuthorizationOwner struct {
	state *objectAuthorizationState
}

type ObjectOwnerSnapshot struct {
	Pending int
	Closing bool
	Closed  bool
}

type objectAuthorizationState struct {
	mu         sync.Mutex
	provider   ObjectAuthorizer
	timeout    time.Duration
	limit      int
	pending    int
	closing    bool
	announcing bool
	announced  bool
	finalizing bool
	closed     bool
	closeErr   error
	done       chan struct{}
}

// NewObjectAuthorizationOwner 业务作用：建立独立provider并发域及固定调用预算，不提前执行授权或关闭借用资源。
// 参数说明：
// - config：非nil的provider、正Timeout和1至MaxObjectExecutions的并发量，超长Timeout收敛到MaxObjectTimeout。
// 返回：可并发借用的owner；非法配置拒绝，不建立队列或后台常驻任务。
func NewObjectAuthorizationOwner(config ObjectAuthorizationConfig) (*ObjectAuthorizationOwner, error) {
	if config.Provider == nil || config.Timeout <= 0 || config.MaxInFlight <= 0 || config.MaxInFlight > MaxObjectExecutions {
		observeObject(ErrObjectInvalid)
		return nil, ErrObjectInvalid
	}
	value := reflect.ValueOf(config.Provider)
	if (value.Kind() == reflect.Pointer || value.Kind() == reflect.Func || value.Kind() == reflect.Map || value.Kind() == reflect.Slice || value.Kind() == reflect.Chan || value.Kind() == reflect.Interface) && value.IsNil() {
		observeObject(ErrObjectInvalid)
		return nil, ErrObjectInvalid
	}
	budget := config.Timeout
	if budget > MaxObjectTimeout {
		budget = MaxObjectTimeout
	}
	state := &objectAuthorizationState{
		provider: config.Provider,
		timeout:  budget,
		limit:    config.MaxInFlight,
		done:     make(chan struct{}),
	}
	objectLogger.Info("object authorization owner ready", "operation", "object_owner_ready", "capacity", config.MaxInFlight)
	return &ObjectAuthorizationOwner{state: state}, nil
}

// Snapshot 业务作用：观察原owner的实际调用责任与永久停止准入事实，不把等待超时解释为退出。
// 参数说明: 无。
// 返回：同锁读取的容量与关闭事实；失效owner拒绝，不提供provider原始句柄。
func (o *ObjectAuthorizationOwner) Snapshot() (ObjectOwnerSnapshot, error) {
	if o == nil || o.state == nil {
		return ObjectOwnerSnapshot{}, ErrObjectUnavailable
	}
	s := o.state
	s.mu.Lock()
	defer s.mu.Unlock()
	return ObjectOwnerSnapshot{
		Pending: s.pending,
		Closing: s.closing,
		Closed:  s.closed,
	}, nil
}

// authorize 业务作用：在原provider域受理单次调用，限制实际并发并使所有观察失败封闭。
// 参数说明：
// - ctx：本次业务预算，不在控制锁内执行宿主context方法。
// - request：在任何宿主回调前已经冻结的原请求材料。
// 返回：只有实际返回Permit且预算仍有效才成功；超时或取消不释放仍在执行的物理名额。
func (s *objectAuthorizationState) authorize(ctx context.Context, request ObjectAuthorizationRequest) error {
	call, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	if err := objectContextError(call); err != nil {
		observeObject(err)
		return err
	}
	s.mu.Lock()
	// 关闭和容量门禁先于启动goroutine；等待者取消不能重新开放已停止的原owner。
	if s.closing {
		s.mu.Unlock()
		observeObject(ErrObjectClosed)
		return ErrObjectClosed
	}
	if s.pending == s.limit {
		s.mu.Unlock()
		observeObject(ErrObjectCapacity)
		return ErrObjectCapacity
	}
	s.pending++
	s.mu.Unlock()
	result := make(chan error, 1)
	go s.execute(call, request, result)
	select {
	case err := <-result:
		// 就绪顺序不能越过原预算，迟到Permit始终不能用于业务放行。
		if budgetErr := objectContextError(call); budgetErr != nil {
			observeObject(budgetErr)
			return budgetErr
		}
		return err
	case <-call.Done():
		err := objectContextError(call)
		observeObject(err)
		return err
	}
}

// objectContextError 业务作用：把调用预算收敛到固定取消或超时类别，并在定时通知延迟时仍拒绝迟到允许。
// 参数说明：
// - ctx：由组件创建的实际调用context，不接受provider的任意错误链。
// 返回：原取消为context.Canceled，期限耗尽为ErrObjectTimedOut；预算仍有效为nil。
func objectContextError(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		if err == context.Canceled {
			return context.Canceled
		}
		return ErrObjectTimedOut
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return ErrObjectTimedOut
	}
	return nil
}

// execute 业务作用：承担真实provider调用与终态观测责任，panic或Goexit不能泄漏名额或制造允许。
// 参数说明：
// - ctx：本次固定预算。
// - request：原请求不可变材料。
// - result：单容量结果通道，观察者先退出也不会阻塞真实清理。
// 返回：只有provider和同步日志实际退出才释放名额，不重试、不关闭借用provider。
func (s *objectAuthorizationState) execute(ctx context.Context, request ObjectAuthorizationRequest, result chan<- error) {
	outcome := ErrObjectProviderFailed
	defer func() {
		// 异常正文不进入诊断；最外层仍承担实际退出责任。
		_ = recover()
		s.release()
	}()
	defer func() {
		result <- outcome
	}()
	defer func() {
		observed := false
		defer func() {
			if !observed {
				outcome = ErrObjectProviderFailed
			}
			_ = recover()
		}()
		observeObject(outcome)
		observed = true
	}()
	if err := objectContextError(ctx); err != nil {
		outcome = err
		return
	}
	decision, err := s.provider.AuthorizeObject(ctx, request)
	if err != nil {
		return
	}
	switch decision {
	case ObjectPermit:
		outcome = objectContextError(ctx)
	case ObjectDeny:
		outcome = ErrObjectDenied
	}
}

// release 业务作用：在真实调用及其终态日志退出后释放原名额，并在关闭门内领取唯一完成责任。
// 参数说明: 无。
// 返回：原owner容量递减；关闭前最后一个真实调用触发最终完成，不重新开放准入。
func (s *objectAuthorizationState) release() {
	s.mu.Lock()
	s.pending--
	finish := s.claimClose()
	s.mu.Unlock()
	if finish {
		s.finishClose()
	}
}

// Close 业务作用：永久停止原provider域的新调用，并等待实际调用和关闭日志全部退出。
// 参数说明：
// - ctx：本次关闭观察预算；取消或期限耗尽不取消原调用预算、不丢失其真实退出责任。
// 返回：真实排干完成才成功；等待超时可再次等待，借用provider本身始终由宿主管理。
func (o *ObjectAuthorizationOwner) Close(ctx context.Context) error {
	return o.Wait(ctx)
}

// StopAdmission 业务作用：无IO地永久撤销原provider域的新调用，供应用在排干前先进入保护态。
// 参数说明: 无。
// 返回：立即完成短内存状态变更；不取消原调用、不关闭provider，仍须Wait观察实际完成。
func (o *ObjectAuthorizationOwner) StopAdmission() {
	if o == nil || o.state == nil {
		return
	}
	s := o.state
	s.mu.Lock()
	// 撤权不等待日志或实际调用，避免应用的保护阶段被外部I/O延迟。
	s.closing = true
	s.mu.Unlock()
}

// Wait 业务作用：停止原准入并承担停止日志、实际调用及最终排干的完整观察责任。
// 参数说明：
// - ctx：本次观察预算，原provider调用及同步日志结束前不能据此释放真实责任。
// 返回：实际排干后原关闭结果；等待失败可再次观察，StopAdmission之后的初始日志由首次Wait承担。
func (o *ObjectAuthorizationOwner) Wait(ctx context.Context) error {
	if o == nil || o.state == nil || ctx == nil {
		return ErrObjectInvalid
	}
	s := o.state
	s.mu.Lock()
	started := !s.announcing
	// 永久撤销准入先于日志及宿主context回调，不能在等待取消后恢复新业务。
	s.closing = true
	s.announcing = true
	s.mu.Unlock()
	if started {
		s.announceClose()
	}
	select {
	case <-s.done:
		return s.closeError()
	default:
	}
	select {
	case <-s.done:
		return s.closeError()
	case <-ctx.Done():
		observeObject(ctx.Err())
		return ctx.Err()
	}
}

// announceClose 业务作用：在锁外记录停止准入，并保证最后调用不能越过初始关闭观测发布完成。
// 参数说明: 无。
// 返回：宣布完成后领取最终排干责任；日志异常保持停止状态并保留固定关闭错误。
func (s *objectAuthorizationState) announceClose() {
	observed := false
	defer func() {
		_ = recover()
		s.mu.Lock()
		if !observed {
			s.closeErr = ErrObjectClose
		}
		s.announced = true
		finish := s.claimClose()
		s.mu.Unlock()
		if finish {
			s.finishClose()
		}
	}()
	objectLogger.Info("object authorization owner closing", "operation", "object_owner_closing")
	observed = true
}

// claimClose 业务作用：在原控制锁内确认准入已停、初始日志已退出且所有真实调用完成。
// 参数说明: 无。
// 返回：唯一调用者取得最终日志及done发布责任时true，其余调用只观察同一关闭事实。
func (s *objectAuthorizationState) claimClose() bool {
	if !s.closing || !s.announced || s.pending != 0 || s.finalizing {
		return false
	}
	s.finalizing = true
	return true
}

// finishClose 业务作用：完成唯一排干观测后发布最终关闭，日志异常也不能丢失完成通知。
// 参数说明: 无。
// 返回：done晚于同步日志实际退出；异常日志留下固定错误，不关闭宿主provider或重新开放调用。
func (s *objectAuthorizationState) finishClose() {
	observed := false
	defer func() {
		_ = recover()
		s.mu.Lock()
		if !observed {
			s.closeErr = ErrObjectClose
		}
		s.closed = true
		s.mu.Unlock()
		close(s.done)
	}()
	objectLogger.Info("object authorization owner drained", "operation", "object_owner_drained")
	observed = true
}

// closeError 业务作用：让重复等待者观察同一实际排干结果，不以新的等待覆盖原关闭错误。
// 参数说明: 无。
// 返回：正常关闭为nil，初始或最终日志异常为固定ErrObjectClose。
func (s *objectAuthorizationState) closeError() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closeErr
}
