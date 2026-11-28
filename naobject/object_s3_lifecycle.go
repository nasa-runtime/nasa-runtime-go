package naobject

import (
	"context"
	"time"
)

// runS3Object 业务作用：在原 store 的实际生命周期内运行一次有界对象调用。
// 参数说明：
// - store：当前原目标与认证资源所有者。
// - ctx：原调用预算，更短的父期限保持有效。
// - kind：固定业务动作，bucket 健康探测不计入对象请求。
// - transferred：从成功响应取得确切传输字节的方法，元数据与探测调用不设置。
// - operation：同步完成签名、网络、正文及关闭的原操作。
// 返回：只交付实际完成的结果。关闭拒绝新动作，已接纳调用继续持有原池和材料。
func runS3Object[T any](store *S3ObjectStore, ctx context.Context, kind objectOperation, transferred func(T) uint64,
	operation func(context.Context, *s3ObjectState) (T, error)) (value T, err error) {
	if store == nil || store.state == nil {
		return value, ErrObjectClosed
	}
	state := store.state
	admitted := false
	defer func() {
		if admitted {
			state.release()
		}
	}()
	if kind < objectOperationCount {
		started := time.Now()
		defer func() {
			// 在归还实际借用前发布结果，等待原调用排干的观察者随后能读到完整事实。
			outcome := classifyObjectOutcome(ctx, err)
			var size uint64
			if outcome == objectSuccess && transferred != nil {
				size = transferred(value)
			}
			state.measurements.record(kind, outcome, time.Since(started), size)
		}()
	}
	if ctx == nil {
		return value, ErrObjectConfig
	}
	if err := ctx.Err(); err != nil {
		return value, err
	}
	state.mu.Lock()
	if state.stopped {
		state.mu.Unlock()
		return value, ErrObjectClosed
	}
	// 先在关闭门禁内登记实际责任，之后的取消不能让其它调用提前释放所用凭据和传输。
	state.active++
	admitted = true
	state.mu.Unlock()
	call, end := context.WithTimeout(ctx, state.timeout)
	defer end()
	return operation(call, state)
}

// release 业务作用：在实际网络及正文关闭之后归还调用责任，并由最后一位调用者接续已停止的退役。
// 参数说明: 无。
// 返回：无返回值。只有最后已接纳调用退出才能清理池和签名材料。
func (s *s3ObjectState) release() {
	s.mu.Lock()
	s.active--
	retire := s.stopped && s.active == 0
	s.mu.Unlock()
	if retire {
		// 关闭已经撤销新调用，最后的实际借用结束后才可释放独立材料。
		s.retire()
	}
}

// StopAdmission 业务作用：立即撤销本代对象池接受新业务的资格。
// 参数说明: 无。
// 返回：首次撤销为真；已有调用自然排干，重复撤销不重新打开或触发第二次清理。
func (s *S3ObjectStore) StopAdmission() bool {
	if s == nil || s.state == nil {
		return false
	}
	state := s.state
	state.mu.Lock()
	if state.stopped {
		state.mu.Unlock()
		return false
	}
	// 新调用和关闭共用此锁，退役动作由当前空闲者或最后实际调用唯一执行。
	state.stopped = true
	idle := state.active == 0
	state.mu.Unlock()
	if idle {
		state.retire()
	}
	return true
}

// Close 业务作用：停止接纳，等待真实对象调用退出并归还独占连接及认证材料。
// 参数说明：
// - ctx：本次观察清理结果的预算，等待退出不能代替仍在运行的调用。
// 返回：清理实际完成时成功。观察超时不撤回关闭资格，后续可继续等待。
func (s *S3ObjectStore) Close(ctx context.Context) error {
	if ctx == nil {
		return ErrObjectConfig
	}
	if s == nil || s.state == nil {
		return nil
	}
	s.StopAdmission()
	select {
	case <-s.state.done:
		return nil
	default:
	}
	select {
	case <-s.state.done:
		return nil
	case <-ctx.Done():
		select {
		case <-s.state.done:
			return nil
		default:
			return ctx.Err()
		}
	}
}

// retire 业务作用：在取得唯一退役责任后先关闭空闲连接，再清理没有使用者的认证正文。
// 参数说明: 无。
// 返回：无返回值，关闭完成通知晚于全部独占资源的实际清理。
func (s *s3ObjectState) retire() {
	s.pool.CloseIdleConnections()
	s.material.erase()
	s.signer = nil
	close(s.done)
}
