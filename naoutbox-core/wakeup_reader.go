package naoutbox_core

import "context"

// DurableOutboxWakeup仅描述明确提交后的本地global提示观察，不提供跨进程消息、lane过滤或持久权威。
type DurableOutboxWakeup interface {
	// SubscribeCommittedAppends 业务作用：取得原持久写侧显式配置的提交提示，不通过来源名创建隐式实例。
	// 参数说明: 无。
	// 返回：只读提示接口；未启用时必须返回ErrWakeupUnavailable，不能以空成功伪装能力。
	SubscribeCommittedAppends() (CommitWakeupReader, error)
}

// DurableOutboxChannelWakeup只借出宿主显式配置的单lane提示观察权，不提供跨进程广播或持久权威。
type DurableOutboxChannelWakeup interface {
	// SubscribeCommittedAppendsChannel 业务作用：取得原写侧固定lane所绑定的提示，不惰性创建任意名称的状态。
	// 参数说明：
	// - channel：符合ValidChannelName的精确lane，不支持通配或归一化。
	// 返回：原实例只读包装；非法名称或无效写侧拒绝，未配置返回ErrWakeupUnavailable，关闭权仍属于宿主。
	SubscribeCommittedAppendsChannel(channel string) (CommitWakeupReader, error)
}

// CommitWakeupReader只授予本地提示观察权；动态私有包装不具备发布或关闭接口。
type CommitWakeupReader interface {
	// SourceGeneration 业务作用：读取观察句柄绑定的原SQL来源代际。
	// 参数说明: 无。
	// 返回：准备时冻结的非零代际，不随同名新来源重定向。
	SourceGeneration() uint64
	// Current 业务作用：取得原实例当前游标，供首次持久轮询前建立观察基线。
	// 参数说明: 无。
	// 返回：当前有效游标；停止后拒绝，不表示积压已经排空。
	Current() (CommitCursor, error)
	// Wait 业务作用：有界等待原游标之后的提示，保持周期轮询由调用方控制。
	// 参数说明：
	// - ctx：本次等待的原期限，可设置周期轮询间隔。
	// - cursor：同一实例先前交付的有效游标。
	// 返回：更新游标或明确错误；取消不产生提交事实，不自动推进原游标或重试。
	Wait(ctx context.Context, cursor CommitCursor) (CommitCursor, error)
	// Snapshot 业务作用：观察原提示所有者数量和排干事实，不授予控制权。
	// 参数说明: 无。
	// 返回：独立数量快照，不包含数据库或事件材料。
	Snapshot() CommitWakeupSnapshot
}

type commitWakeupReader struct {
	state *commitWakeupState
}

// Reader 业务作用：交付只读观察包装，防止借用者通过接口断言获得通知或关闭权。
// 参数说明: 无。
// 返回：原实例固定观察接口；nil或零值所有者返回nil。
func (w *CommitWakeup) Reader() CommitWakeupReader {
	if w == nil || w.state == nil {
		return nil
	}
	return commitWakeupReader{state: w.state}
}

// SourceGeneration 业务作用：读取窄观察包装冻结的原来源身份。
// 参数说明: 无。
// 返回：构造时保存的来源代际，不查询全局名称。
func (r commitWakeupReader) SourceGeneration() uint64 {
	return r.state.sourceGeneration
}

// Snapshot 业务作用：通过只读包装观察原实例的有界责任。
// 参数说明: 无。
// 返回：与所有者共享状态的独立快照，不提供状态写入口。
func (r commitWakeupReader) Snapshot() CommitWakeupSnapshot {
	return r.state.snapshot()
}

// Current 业务作用：在原实例未停止时取得首次观察基线。
// 参数说明: 无。
// 返回：绑定此实例的游标；停止时拒绝，游标不包含持久消息偏移。
func (r commitWakeupReader) Current() (CommitCursor, error) {
	s := r.state
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return CommitCursor{}, ErrWakeupStopped
	}
	return CommitCursor{
		owner:      s,
		generation: s.generation,
	}, nil
}

// Wait 业务作用：用同一门禁比较代际和订阅通道，避免持久轮询结束附近的提交提示丢失。
// 参数说明：
// - ctx：原等待预算，不在内部创建续期或计时器。
// - cursor：原实例交付且未超前的游标。
// 返回：新提示或错误；受理的额度持续到最终观察及defer实际结束。
func (r commitWakeupReader) Wait(ctx context.Context, cursor CommitCursor) (next CommitCursor, err error) {
	s := r.state
	if ctx == nil {
		s.observe(ErrWakeupInvalid, 1)
		return CommitCursor{}, ErrWakeupInvalid
	}
	if err := ctx.Err(); err != nil {
		s.observe(err, 1)
		return CommitCursor{}, err
	}
	changed, err := s.enterWaiter(cursor)
	if err != nil {
		s.observe(err, 1)
		return CommitCursor{}, err
	}
	defer s.leave(false)
	err = ErrInterrupted
	defer func() {
		s.observe(err, 1)
	}()
	if err := ctx.Err(); err != nil {
		return CommitCursor{}, err
	}
	if changed != nil {
		select {
		case <-changed:
		case <-ctx.Done():
			return CommitCursor{}, ctx.Err()
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		// 停止唤醒只解除等待，不允许被误解为又一次数据库提交。
		return CommitCursor{}, ErrWakeupStopped
	}
	return CommitCursor{
		owner:      s,
		generation: s.generation,
	}, nil
}

// enterWaiter 业务作用：复验游标所有者并立即限制等待数量，比较与订阅均在同一门禁完成。
// 参数说明：
// - cursor：先前观察的原实例游标。
// 返回：需要等待的通道；已有新代际时通道为nil，失败不占用额度。
func (s *commitWakeupState) enterWaiter(cursor CommitCursor) (<-chan struct{}, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if cursor.owner != s || cursor.generation > s.generation {
		// 同名来源或相同数字代际不能使另一实例游标获得观察资格。
		return nil, ErrWakeupInvalid
	}
	if s.stopped {
		return nil, ErrWakeupStopped
	}
	if s.waiters >= s.maxWaiters {
		return nil, ErrWakeupCapacity
	}
	if s.waiters == 0 && !s.publishing {
		s.idle = make(chan struct{})
	}
	s.waiters++
	if cursor.generation < s.generation {
		return nil, nil
	}
	return s.changed, nil
}
