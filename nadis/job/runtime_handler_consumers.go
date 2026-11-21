package job

// NewDispatchConsumer 业务作用：为自动续租共同域装配唯一普通消费owner，复用原有子执行器的共同容量和保护。
// 参数说明: 无。
// 返回：同一消费者状态的新wrapper；空域或初始窗口域拒绝，缺普通角色返回ErrHandlerNotFound。纯内存构造，不登记、读取、启动循环或接管客户端关闭。
func (e *RuntimeHandlerExecutor) NewDispatchConsumer() (*DispatchConsumer, error) {
	if e == nil || e.state == nil || !e.state.renewing {
		return nil, ErrRuntimeHandlerExecutor
	}
	s := e.state
	if s.ordinary == nil {
		return nil, ErrHandlerNotFound
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dispatch == nil {
		// 首次交付前只建立私有游标与读取责任，不能通过另一构造器产生独立业务permit。
		consumer, err := newDispatchConsumer(s.ordinary)
		if err != nil {
			return nil, err
		}
		consumer.state.admission = s.admission
		s.dispatch = consumer.state
	}
	return &DispatchConsumer{
		state: s.dispatch,
	}, nil
}

// NewNotificationConsumer 业务作用：为自动续租共同域装配唯一通知消费owner，保留原通知去重及共同子业务责任。
// 参数说明: 无。
// 返回：同一消费者状态的新wrapper；空域或初始窗口域拒绝，缺Fanout角色返回ErrHandlerNotFound。不订阅、登记、运行心跳或创建后台工作。
func (e *RuntimeHandlerExecutor) NewNotificationConsumer() (*FanoutNotificationConsumer, error) {
	if e == nil || e.state == nil || !e.state.renewing {
		return nil, ErrRuntimeHandlerExecutor
	}
	s := e.state
	if s.fanout == nil {
		return nil, ErrHandlerNotFound
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.notification == nil {
		// 通知许可与Handler共同permit分别有界，重复取句柄不重建物理通知或loop占用。
		s.notification = newFanoutNotificationConsumer(s.fanout).state
	}
	return &FanoutNotificationConsumer{
		state: s.notification,
	}, nil
}
