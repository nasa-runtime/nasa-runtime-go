package nasecret

import "context"

// Use 业务作用：为一个实际请求固定同代材料读取作用域，退役期间仍保护已受理请求的读取责任。
// 参数说明：
// - ctx：开始请求前的取消与期限；action自行遵守业务取消，已经开始的回调、Copy和日志必须真实退出。
// - action：同步业务作用域，只通过Reader取得独立副本；应等待自己启动的子操作，不得在作用域外继续使用Reader。
// 返回：保留action原错误、panic或Goexit；作用域退出先停止新的Copy，再等已进入Copy和终态日志结束，不销毁已移交字节。
func (o *SnapshotOwner) Use(ctx context.Context, action func(*SnapshotReader) error) (err error) {
	var scope *snapshotReadScope
	normal := false
	defer func() {
		if scope != nil {
			// 先撤销逃逸Reader的新读取权，再等待已经取得资格的Copy，不能用action返回替代它们的真实完成。
			scope.finishScope()
			defer scope.owner.releaseUse()
		}
		observed := err
		if !normal {
			observed = nil
		}
		observeSnapshotOwner(1, normal && err == nil, observed)
	}()
	if ctx == nil || action == nil || o == nil || o.state == nil {
		normal = true
		return ErrSnapshotOwnerInvalid
	}
	if err := ctx.Err(); err != nil {
		normal = true
		return err
	}
	s := o.state
	s.mu.Lock()
	// 退役之后不授予新请求读取权，既有作用域可继续使用同代材料直至真实退出。
	if s.closing {
		s.mu.Unlock()
		normal = true
		return ErrSnapshotOwnerClosed
	}
	if s.uses >= s.useLimit {
		s.mu.Unlock()
		normal = true
		return ErrSnapshotOwnerCapacity
	}
	s.uses++
	scope = &snapshotReadScope{
		owner: s,
		open:  true,
		done:  make(chan struct{}),
	}
	s.mu.Unlock()
	err = action(&SnapshotReader{scope: scope})
	normal = true
	return err
}

// finishScope 业务作用：在业务回调退出时撤下Reader资格，并保留所有已进入复制的真实责任。
// 参数说明: 无。
// 返回：只有本作用域已进入的Copy及其底层日志全部结束才返回，不用取消把它们转移到后台。
func (f *snapshotReadScope) finishScope() {
	f.owner.mu.Lock()
	f.open = false
	if f.copies == 0 {
		close(f.done)
	}
	f.owner.mu.Unlock()
	<-f.done
}

// Copy 业务作用：在有效请求作用域内读取固定材料的独立字节，过期Reader不能延长旧代存储寿命。
// 参数说明：
// - ctx：复制前后取消与期限，不抢占已经开始的同步复制或日志。
// - id：沿材料身份规则的确切ID，不重新解释配置或访问外部来源。
// 返回：命中交付独立副本和true，正常缺失为nil、false、nil；作用域结束、容量不足或非法输入拒绝，成功副本由调用方清除。
func (r *SnapshotReader) Copy(ctx context.Context, id string) (body []byte, found bool, err error) {
	acquired, normal := false, false
	var scope *snapshotReadScope
	defer func() {
		if acquired {
			defer scope.releaseCopy()
		}
		if !normal {
			observeSnapshotOwner(2, false, nil)
		}
	}()
	if ctx == nil || r == nil || r.scope == nil {
		normal = true
		observeSnapshotOwner(2, false, ErrSnapshotOwnerInvalid)
		return nil, false, ErrSnapshotOwnerInvalid
	}
	// 固定本次调用的作用域，外部context或日志修改宿主句柄变量不能转移已取得的复制责任。
	scope = r.scope
	if err := ctx.Err(); err != nil {
		normal = true
		observeSnapshotOwner(2, false, err)
		return nil, false, err
	}
	f := scope
	s := f.owner
	s.mu.Lock()
	// 已受理请求在Owner关闭期间仍可读取；真正的资格来自未退出的作用域，不能只凭仍持有Reader变量。
	if !f.open {
		s.mu.Unlock()
		normal = true
		observeSnapshotOwner(2, false, ErrSnapshotOwnerClosed)
		return nil, false, ErrSnapshotOwnerClosed
	}
	if s.copies >= s.copyLimit {
		s.mu.Unlock()
		normal = true
		observeSnapshotOwner(2, false, ErrSnapshotOwnerCapacity)
		return nil, false, ErrSnapshotOwnerCapacity
	}
	f.copies++
	s.copies++
	acquired = true
	s.mu.Unlock()
	observeSnapshotOwner(2, true, nil)
	// 底层拥有未交付副本及其日志异常清除责任；外层只在实际返回后归还复制资格，不附加正文交付日志。
	body, found, err = s.material.Copy(ctx, id)
	normal = true
	return body, found, err
}

// releaseCopy 业务作用：在底层复制及其终态日志真实结束后归还全局与作用域额度。
// 参数说明: 无。
// 返回：作用域已退出且最后一次Copy结束时解除其等待，不清除已经交付的独立副本。
func (f *snapshotReadScope) releaseCopy() {
	s := f.owner
	s.mu.Lock()
	f.copies--
	s.copies--
	if !f.open && f.copies == 0 {
		close(f.done)
	}
	s.mu.Unlock()
}

// Generation 业务作用：让业务关联该Reader所属的固定材料代号，不取得读取或延长存活资格。
// 参数说明: 无。
// 返回：固定代号，nil或零值返回0；作用域退出后仍可观察代号，但Copy继续拒绝。
func (r *SnapshotReader) Generation() uint64 {
	if r == nil || r.scope == nil {
		return 0
	}
	return r.scope.owner.material.Snapshot().Generation
}

// releaseUse 业务作用：在请求、所有已进入复制和请求终态日志结束后归还名额，并接续已请求的唯一材料退役。
// 参数说明: 无。
// 返回：真实在途减一，最后使用者负责完成关闭；等待者超时不会遗失清理责任。
func (s *snapshotOwnerState) releaseUse() {
	s.mu.Lock()
	s.uses--
	finish := s.claimOwnerClose()
	s.mu.Unlock()
	if finish {
		s.finishOwnerClose()
	}
}
