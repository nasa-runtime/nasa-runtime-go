package nagrpc

import (
	"context"
	"errors"
	"sync"
)

var (
	ErrDiscoveryAdmission         = errors.New("nagrpc: current discovery admission rejected")
	ErrDiscoverySubmissionUnknown = errors.New("nagrpc: discovery submission outcome unknown")
	ErrDiscoveryCallExit          = errors.New("nagrpc: admitted discovery call ended abnormally")
)

// submitCall 业务作用：在提供者权威仍有效时一次性交接本地业务任务，并保留实际执行责任。
// 参数说明：
// - ctx：本次查询、建连和业务共享的原预算。
// - candidate：本次查询选择的完整实例，提交时按原事实复验。
// - observed：共享来源模式下保留的同一原候选凭据。
// - run：唯一可被登记的实际调用任务。
// 返回：真实任务退出后交付结果。没有登记时原业务未执行，已登记后提供者异常返回不允许隐式重放。
func (s *discoveryClientState) submitCall(ctx context.Context, candidate DiscoveryCandidate, observed *discoveryObservationSelection, run func() error) (err error) {
	var mu sync.Mutex
	open, submitted, duplicate := true, false, false
	var blocked error
	done := make(chan error, 1)
	normal := false
	defer func() {
		if !normal {
			_ = recover()
		}
		mu.Lock()
		open = false
		accepted, repeated, rejection := submitted, duplicate, blocked
		mu.Unlock()
		if accepted {
			// 任一提供者结局都必须等待已登记任务，避免提前释放借用或重用业务结果缓冲。
			actual := <-done
			if !normal || err != nil || repeated {
				err = errors.Join(ErrDiscoverySubmissionUnknown, actual)
			} else {
				err = actual
			}
			return
		}
		if cause := ctx.Err(); cause != nil {
			err = cause
		} else if rejection != nil {
			err = rejection
		} else {
			err = ErrDiscoveryAdmission
		}
	}()
	submit := func() error {
		mu.Lock()
		defer mu.Unlock()
		// 迟到与重复回调不能办理第二次交接，已登记的原任务由调用方等待。
		if !open {
			return ErrDiscoveryAdmission
		}
		if submitted {
			duplicate = true
			return ErrDiscoveryAdmission
		}
		if cause := ctx.Err(); cause != nil {
			blocked = cause
			return cause
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.closed {
			blocked = ErrDiscoveryClientClosed
			return blocked
		}
		// 与关闭同锁登记唯一有界任务。提供者持锁期间只交接本地任务，网络由实际执行者承担。
		submitted = true
		go runDiscoveryCall(run, done)
		return nil
	}
	if observed != nil {
		err = observed.watch.SubmitIfCurrent(ctx, observed.candidate, observed.strict, submit)
	} else {
		err = s.provider.SubmitIfCurrent(ctx, s.service, candidate, submit)
	}
	normal = true
	return err
}

// runDiscoveryCall 业务作用：承担一次已登记的业务，异常结束也必须归还原通道责任。
// 参数说明：
// - run：原提供者允许的唯一实际调用任务。
// - done：容量为一的实际终态通道，由原调用者读取。
// 返回：业务真实结束后交付结果，panic 或 Goexit 使用固定错误。
func runDiscoveryCall(run func() error, done chan<- error) {
	var err error
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			err = ErrDiscoveryCallExit
		}
		done <- err
	}()
	err = run()
	completed = true
}
