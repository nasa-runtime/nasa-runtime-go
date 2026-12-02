package nadisc

import (
	"slices"
	"time"
)

// Publish 业务作用：用本轮完整集合原子替换本服务证据，权威空集立即撤回全部旧候选。
// 参数说明：
// - instances：完整实例列表，调用返回前不并发修改；空列表明确表示没有实例。
// - evidence：这次读取实际使用的证据等级。
// 返回：已被采用时成功。期限耗尽、旧代、重复或较旧轮次均不能发布。不完整数据使本轮按固定失败收尾。
func (r Refresh) Publish(instances []Instance, evidence EvidenceKind) error {
	o := r.owner
	if o == nil || r.ctx == nil {
		return ErrConfig
	}
	if err := r.ctx.Err(); err != nil {
		return err
	}
	if evidence < EvidenceStatic || evidence > EvidenceBackendHealth {
		if err := r.Fail(FailureIncomplete); err != nil {
			return err
		}
		return ErrEvidence
	}
	data, err := freezeMembers(instances, o.policy)
	if err != nil {
		if err := r.Fail(FailureIncomplete); err != nil {
			return err
		}
		return ErrEvidence
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if err := r.ctx.Err(); err != nil {
		return err
	}
	if err := r.checkOrderLocked(); err != nil {
		return err
	}
	if o.sequence == ^uint64(0) {
		return ErrClosed
	}
	now := time.Now()
	if o.current != nil && o.current.evidence == evidence && (o.validUntil.IsZero() || now.Before(o.validUntil)) {
		data.reuseMembers(o.current)
		if o.shared != nil && slices.Equal(data.ordered, o.current.ordered) {
			// 等值回读继续共享同一组不可变正文，发布序号仍独立推进，旧整组维护票据随之失效。
			data = o.current
		}
	}
	if data != o.current && !o.shared.replaceSnapshot(o.current, data) {
		// 共享容量不足不会替换已有证据，旧路由只在原失败宽限内保有资格。
		o.applied = r.order
		o.failTemporaryLocked(ErrCapacity)
		return ErrCapacity
	}
	data.observedAt, data.evidence = now, evidence
	var validUntil time.Time
	if evidence != EvidenceStatic {
		validUntil = now.Add(o.policy.MaxAge)
	}
	// 先完成复制和候选资格继承，再将新证据、绝对期限和轮次一并发布。
	o.applied, o.current, o.validUntil, o.lastError = r.order, data, validUntil, nil
	o.sequence++
	return nil
}

// Fail 业务作用：记录本轮无法取得完整证据的事实，按分类限制或撤销旧证据。
// 参数说明：
// - reason：临时失联、权威失效或不完整证据的固定类别。
// 返回：当前轮次被采用时成功。已超时的实际读取可以发布本轮失败，旧代、较旧轮次或关闭后无权改动当前状态。
func (r Refresh) Fail(reason Failure) error {
	o := r.owner
	if o == nil || reason < FailureTemporary || reason > FailureIncomplete {
		return ErrConfig
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if err := r.checkOrderLocked(); err != nil {
		return err
	}
	o.applied = r.order
	switch reason {
	case FailureAuthority:
		// 鉴权或范围失效后不能借故障宽限继续使用原地址。
		o.shared.replaceSnapshot(o.current, nil)
		o.current, o.validUntil, o.lastError = nil, time.Time{}, ErrAuthority
	case FailureIncomplete:
		// 不完整结果既不能发布新候选也不能保留旧候选作为有效路由。
		o.shared.replaceSnapshot(o.current, nil)
		o.current, o.validUntil, o.lastError = nil, time.Time{}, ErrEvidence
	default:
		o.failTemporaryLocked(ErrUnavailable)
	}
	return nil
}

// failTemporaryLocked 业务作用：只在声明的失败宽限内保留已发布证据和对应共享额度。
// 参数说明：
// - failure：最近一轮读取或共享容量的真实失败。
// 返回：已发布证据和最后失败同步更新，调用者须持有观察锁。
func (o *Observation) failTemporaryLocked(failure error) {
	o.lastError = failure
	if o.current == nil || o.policy.StaleIfError == 0 {
		o.shared.replaceSnapshot(o.current, nil)
		o.current, o.validUntil = nil, time.Time{}
		return
	}
	// 宽限从最后一次完整读取起算，并且只能收紧既有证据期限，连续失败无法续期。
	grace := o.current.observedAt.Add(o.policy.StaleIfError)
	if o.validUntil.IsZero() || grace.Before(o.validUntil) {
		o.validUntil = grace
	}
}

// checkOrderLocked 业务作用：统一验证所有观测结果仍拥有本代、未采用的顺序资格。
// 参数说明: 无。
// 返回：关闭、旧代或已经被新证据取代时拒绝。调用者持有原观察锁。
func (r Refresh) checkOrderLocked() error {
	o := r.owner
	if o.closed || o.generation == 0 {
		return ErrClosed
	}
	if o.generation != r.generation || r.order <= o.applied {
		return ErrSuperseded
	}
	return nil
}
