package napp

import "context"

// constructInitializerTasks 业务作用：在全部初始化和其它组件Start完成后串行构造暂存正文，任一失败均不启动任何任务。
// 参数说明：
// - ctx：同一启动期限，工厂之间不重新授予预算；永久任务正文以后使用任务组的独立context。
// 返回：全部非nil正文完成交接后nil；错误或panic记录对应任务的工厂失败，原初始化owner保留资源。
func (s *TaskSupervisor) constructInitializerTasks(ctx context.Context) error {
	for index, factory := range s.factories {
		if factory == nil {
			continue
		}
		// 未取得最终启动资格之前不能进入下一工厂；真实工厂栈和输出仍属于Application启动责任。
		if err := ctx.Err(); err != nil {
			return err
		}
		s.application.gate.mu.RLock()
		stopped := s.application.gate.closed
		s.application.gate.mu.RUnlock()
		if stopped {
			return ErrClosed
		}
		run, err := constructInitializerTask(ctx, factory)
		if err == nil && run == nil {
			err = ErrTaskPlan
		}
		s.mu.Lock()
		if err != nil {
			s.failed = true
			s.results[index].FactoryFailed = true
			s.results[index].Outcome = TaskFailed
			s.results[index].Err = err
		} else {
			s.tasks[index].Run = run
		}
		s.mu.Unlock()
		observeInitializerTaskFactory(s.id, index, err)
		if err != nil {
			return err
		}
	}
	// 最后一处输出也消费启动预算，不能因没有下一轮检查而把过期构造放行。
	return ctx.Err()
}

// constructInitializerTask 业务作用：隔离单个暂存工厂的panic内容，构造调用结束之前不交付正文。
// 参数说明：
// - ctx：原启动预算，工厂不得把它用作永久任务context。
// - factory：已冻结的非nil任务构造函数，只构造闭包，不提前运行永久工作。
// 返回：正文或原错误，panic转固定ErrTaskFactoryPanic；未交付部分状态由工厂自行处理。
func constructInitializerTask(ctx context.Context, factory func(context.Context) (func(context.Context) error, error)) (run func(context.Context) error, err error) {
	defer func() {
		if recover() != nil {
			err = ErrTaskFactoryPanic
		}
	}()
	return factory(ctx)
}
