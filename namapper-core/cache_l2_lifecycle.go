package namapper_core

import "context"

// enter 业务作用：在接触原后端前按冻结声明裁决输入、预算、关闭态及全调用容量，不排队占用无限等待者。
// 参数说明：
// - ctx：原调用预算，不能在控制锁内执行宿主方法。
// - key：原非空命名空间。
// - hashKey：字段操作的非空查询身份。
// - namespace：允许清理命名空间时字段为空。
// 返回：已经计入真实责任的原私有状态；拒绝不调用后端或loader。
func (c *SingleFlightMapperL2Cache) enter(ctx context.Context, key, hashKey string, namespace bool) (*singleFlightMapperCacheState, error) {
	if c == nil || c.state == nil || ctx == nil {
		observeMapperCache(ctx, true, ErrMapperCacheInvalid)
		return nil, ErrMapperCacheInvalid
	}
	state := c.state
	if key == "" || !namespace && hashKey == "" {
		observeMapperCache(ctx, true, ErrMapperCacheInvalid)
		return nil, ErrMapperCacheInvalid
	}
	if len(key) > state.config.MaxKeyBytes || len(hashKey) > state.config.MaxKeyBytes-len(key) {
		observeMapperCache(ctx, true, ErrMapperCacheCapacity)
		return nil, ErrMapperCacheCapacity
	}
	if _, err := state.admit(ctx); err != nil {
		return nil, err
	}
	return state, nil
}

// admit 业务作用：为已经完成参数预检的单次操作或完整批次登记原调用责任，关闭不能越过已接纳工作。
// 参数说明：
// - ctx：非nil原预算，宿主回调在控制锁外执行。
// 返回：预算拒绝标记与原错误，成功为false和nil；关闭或容量拒绝标记为false，不从错误正文猜来源，成功后必须归还一次真实责任。
func (state *singleFlightMapperCacheState) admit(ctx context.Context) (bool, error) {
	if err := ctx.Err(); err != nil {
		observeMapperCache(ctx, true, err)
		return true, err
	}
	state.mu.Lock()
	var err error
	if state.closed {
		err = ErrMapperCacheClosed
	} else if state.active == state.config.MaxInFlight {
		err = ErrMapperCacheCapacity
	} else {
		state.active++
	}
	state.mu.Unlock()
	if err != nil {
		observeMapperCache(ctx, true, err)
		return false, err
	}
	return false, nil
}

// releaseFlight 业务作用：只在最后一个真实加载者或等待者退出后删除原查询互斥，避免同字段出现两个并行loader。
// 参数说明：
// - identity：真实两段身份，不以分隔符拼接。
// - flight：本次登记的原互斥单元。
// 返回：减少一个引用，最后引用离开后回收原条目，不调用后端或日志。
func (s *singleFlightMapperCacheState) releaseFlight(identity [2]string, flight *mapperCacheFlight) {
	s.mu.Lock()
	flight.refs--
	if flight.refs == 0 && s.flights[identity] == flight {
		delete(s.flights, identity)
	}
	s.mu.Unlock()
}

// leave 业务作用：在真实后端、loader、票据执行或撤销及终态诊断退出后归还责任，关闭观察不能提前放行依赖释放。
// 参数说明: 无。
// 返回：减少原在途数；关闭门禁及其诊断也已完成时发布排干事实。
func (s *singleFlightMapperCacheState) leave() {
	s.mu.Lock()
	s.active--
	s.finishDrain()
	s.mu.Unlock()
}

// finishDrain 业务作用：在持有原控制锁时发布唯一排干完成，调用退出与关闭诊断均不得被等待超时替代。
// 参数说明: 无。
// 返回：条件完整时关闭唯一完成信号，重复观察不重复发布。
func (s *singleFlightMapperCacheState) finishDrain() {
	if s.closed && !s.stopping && s.active == 0 && !s.drained {
		s.drained = true
		close(s.done)
	}
}

// StopAdmission 业务作用：立即禁止本包装器及其旧句柄的新调用，不取消已经接纳的回源或接管后端关闭。
// 参数说明: 无。
// 返回：关闭态先于INFO诊断生效；已有调用仍可在原预算内完成写回，日志异常也不恢复准入。
func (c *SingleFlightMapperL2Cache) StopAdmission() error {
	if c == nil || c.state == nil {
		return ErrMapperCacheInvalid
	}
	state := c.state
	state.mu.Lock()
	if state.closed {
		state.mu.Unlock()
		return nil
	}
	// 先封闭入口再锁外观察；关闭输出仍是排干责任的一部分，不能先发布已完成。
	state.closed, state.stopping = true, true
	state.mu.Unlock()
	defer func() {
		state.mu.Lock()
		state.stopping = false
		state.finishDrain()
		state.mu.Unlock()
	}()
	mapperCacheLogger.Info("Mapper L2 cache admission closed", "operation", "cache_admission_closed")
	return nil
}

// Close 业务作用：先停止新调用，再按原观察预算等待全部同步后端、loader及清理票据真正结束。
// 参数说明：
// - ctx：本次等待预算，超时只结束观察，不释放实际调用责任或刷新其预算。
// 返回：排干确认后nil；取消或期限保留关闭态及在途责任，可再次观察，不调用后端Close。
func (c *SingleFlightMapperL2Cache) Close(ctx context.Context) error {
	if c == nil || c.state == nil || ctx == nil {
		return ErrMapperCacheInvalid
	}
	frozen := *c
	state := frozen.state
	if err := frozen.StopAdmission(); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		err := ctx.Err()
		observeMapperCache(ctx, true, err)
		return err
	case <-state.done:
	}
	if err := ctx.Err(); err != nil {
		observeMapperCache(ctx, true, err)
		return err
	}
	mapperCacheLogger.InfoContext(ctx, "Mapper L2 cache drain completed", "operation", "cache_wait_complete")
	return nil
}

// Snapshot 业务作用：读取本包装器的真实调用、尚未消费的清理票据与互斥规模，不访问后端或暴露业务缓存身份。
// 参数说明: 无。
// 返回：固定关闭、排干、在途及活跃字段数快照；零值拒绝，不将等待者数解释为数据库尝试量。
func (c *SingleFlightMapperL2Cache) Snapshot() (MapperCacheSnapshot, error) {
	if c == nil || c.state == nil {
		return MapperCacheSnapshot{}, ErrMapperCacheInvalid
	}
	state := c.state
	state.mu.Lock()
	defer state.mu.Unlock()
	return MapperCacheSnapshot{
		Closed:   state.closed,
		Drained:  state.drained,
		InFlight: state.active,
		Flights:  len(state.flights),
	}, nil
}
