package job

import "time"

// supervisedConsumerPhase 业务作用：在同节点唯一心跳控制锁内统一复验两角色新读取资格，区分恢复暂停与永久排干。
// 参数说明：
// - r：消费者冻结的完整Registry，不能以其它节点的确认补足当前声明。
// - h：构造时已绑定同Registry的恢复监督，候选代次不授予读取权。
// 返回：原剩余窗口、正式采用订阅和封闭阶段；失权或未知拒绝，不获取网络或本地业务容量。
func supervisedConsumerPhase(r *executorRegistryState, h *heartbeatLoopState) (fanoutSignalPhase, time.Duration, *fanoutSubscriptionState, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	h.mu.Lock()
	defer h.mu.Unlock()
	// 旧节点窗口耗尽必须立即永久撤权，不能等待可能阻塞在诊断中的心跳主控先观察。
	if r.checkLivenessLocked(time.Now()) != nil || r.authorityStarted.IsZero() || r.registrationUncertain || r.heartbeatLoop != h || !h.started || !h.active || h.stopped || h.acknowledged == 0 {
		return 0, 0, nil, ErrFanoutSignalLoopAuthority
	}
	remaining := r.remainingLocked(time.Now())
	if remaining <= 0 {
		return 0, 0, nil, ErrFanoutSignalLoopAuthority
	}
	for _, declaration := range r.declarations {
		if _, retired := r.retiredCapabilities[declaration]; retired {
			continue
		}
		if _, confirmed := r.confirmedWorkers[declaration]; !confirmed {
			// 同一owner中的缺席声明不能由另一个角色的历史确认补足。
			return 0, remaining, nil, ErrFanoutSignalLoopAuthority
		}
	}
	if h.explicitDrain {
		return fanoutSignalDraining, remaining, nil, nil
	}
	if h.lost || h.recovery != nil || h.intent != ExecutorActive || r.active || r.pendingHeartbeat != nil || r.confirmedState != "ACTIVE" {
		// 恢复候选即使已经全ACK也不能读取，只有主控真正发布ACTIVE及新引用后才能继续。
		return fanoutSignalPaused, remaining, h.subscription, nil
	}
	if h.subscription == nil {
		return 0, remaining, nil, ErrFanoutSignalLoopAuthority
	}
	return fanoutSignalReady, remaining, h.subscription, nil
}
