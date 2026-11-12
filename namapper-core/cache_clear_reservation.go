package namapper_core

import (
	"context"
	"errors"
	"log/slog"
	"sync"
)

var ErrMapperCacheClearUsed = errors.New("namapper: cache clear reservation already consumed")
var ErrMapperCacheClearCancelled = errors.New("namapper: cache clear reservation cancelled without execution")
var ErrMapperCacheClearAbnormal = errors.New("namapper: cache clear reservation exited abnormally")

// MapperCacheClearReservation 持有原owner一次完整清理责任，获得者必须执行或撤销，等待超时不归还实际责任。
type MapperCacheClearReservation struct {
	state *mapperCacheClearReservationState
}

type mapperCacheClearReservationState struct {
	mu      sync.Mutex
	phase   uint8
	owner   *singleFlightMapperCacheState
	targets []string
	creator context.Context
	done    chan struct{}
	report  MapperCacheClearReport
	err     error
}

const (
	cacheClearReserved uint8 = iota + 1
	cacheClearExecuting
	cacheClearCancelling
	cacheClearFinished
)

// ReserveClear 业务作用：在原准入开放时为后续确认动作预留完整有界清理责任，关闭后不能越过尚未裁决的工作。
// 参数说明：
// - ctx：预留阶段的原预算及任务身份，不自动替代后续执行的原提交回调预算。
// - keys：已授权的完整命名空间列表，预算与ClearKeys相同，在任何宿主回调前复制。
// 返回：唯一可执行或撤销的票据；不执行后端，不创建等待goroutine，使用者必须在提交确认后执行或在不执行时撤销。
func (c *SingleFlightMapperL2Cache) ReserveClear(ctx context.Context, keys []string) (*MapperCacheClearReservation, error) {
	owner, targets, err := c.prepareClear(ctx, keys)
	if err != nil {
		return nil, err
	}
	state := &mapperCacheClearReservationState{
		phase:   cacheClearReserved,
		owner:   owner,
		targets: targets,
		creator: ctx,
		done:    make(chan struct{}),
		report: MapperCacheClearReport{
			Requested: len(targets),
			Skipped:   len(targets),
		},
	}
	if _, err := owner.admit(ctx); err != nil {
		return nil, err
	}
	published := false
	defer func() {
		if !published {
			state.finish(state.report, ErrMapperCacheClearAbnormal)
		}
	}()
	mapperCacheLogger.DebugContext(ctx, "Mapper cache clear reserved", "operation", "cache_clear_reserved", "requested", len(targets))
	published = true
	return &MapperCacheClearReservation{state: state}, nil
}

// Execute 业务作用：只消费一次原清理票据，已经接纳的责任可在owner停止准入后完成，不重新取得关闭门禁。
// 参数说明：
// - ctx：实际执行的原预算；事务适配器须使用原提交回调context，不在内部刷新期限。
// 返回：真实完整或部分报告与首个原错误；重复或撤销后拒绝，panic原样传播且Goexit继续展开，Wait可观察稳定异常分类。
func (r *MapperCacheClearReservation) Execute(ctx context.Context) (report MapperCacheClearReport, err error) {
	if r == nil || r.state == nil || ctx == nil {
		return report, ErrMapperCacheInvalid
	}
	state := r.state
	state.mu.Lock()
	if state.phase != cacheClearReserved {
		state.mu.Unlock()
		observeMapperCache(ctx, true, ErrMapperCacheClearUsed)
		return report, ErrMapperCacheClearUsed
	}
	// 先消费执行权再进入宿主预算及SDK，复制句柄或并发撤销都不能启动第二次删除。
	state.phase = cacheClearExecuting
	owner, targets := state.owner, state.targets
	state.mu.Unlock()
	report.Requested, report.Skipped = len(targets), len(targets)
	completed := false
	defer func() {
		report.Skipped = report.Requested - report.Attempted
		if !completed {
			err = ErrMapperCacheClearAbnormal
		}
		observed := false
		defer func() {
			if !observed {
				err = ErrMapperCacheClearAbnormal
			}
			state.finish(report, err)
		}()
		observeMapperCache(ctx, completed, err)
		observed = true
	}()
	err = owner.clearBatch(ctx, targets, &report)
	completed = true
	return report, err
}

// Cancel 业务作用：撤销尚未开始的原清理意图，回滚或提交未确认时不触发任何缓存删除。
// 参数说明: 无。
// 返回：成功消费未执行票据为true；已经执行、撤销或结束时false，不取消正在进行的SDK或提前释放其责任。
func (r *MapperCacheClearReservation) Cancel() (bool, error) {
	if r == nil || r.state == nil {
		return false, ErrMapperCacheInvalid
	}
	state := r.state
	state.mu.Lock()
	if state.phase != cacheClearReserved {
		state.mu.Unlock()
		return false, nil
	}
	// 先撤销执行权，再锁外观察；日志尚未退出时仍不能发布已排干或允许晚到执行。
	state.phase = cacheClearCancelling
	ctx, report := state.creator, state.report
	state.mu.Unlock()
	defer func() {
		state.finish(report, ErrMapperCacheClearCancelled)
	}()
	mapperCacheLogger.InfoContext(ctx, "Mapper cache clear cancelled before execution", "operation", "cache_clear_cancelled", "requested", report.Requested)
	return true, nil
}

// finish 业务作用：在真实SDK、defer及诊断结束后归还唯一owner责任并发布不可变票据结果。
// 参数说明：
// - report：本次真实完整或部分计数。
// - err：原执行原因、稳定撤销或异常分类，不格式化原错误。
// 返回：清空命名空间、预算及owner引用，归还责任后关闭唯一完成信号；只由已消费票据的原执行栈调用一次。
func (s *mapperCacheClearReservationState) finish(report MapperCacheClearReport, err error) {
	s.mu.Lock()
	owner := s.owner
	s.phase = cacheClearFinished
	s.report, s.err = report, err
	s.owner, s.targets, s.creator = nil, nil, nil
	s.mu.Unlock()
	owner.leave()
	close(s.done)
}

// Wait 业务作用：观察票据真实完成或撤销，等待预算失效不消费执行权或归还尚在使用的资源。
// 参数说明：
// - ctx：本次独立观察预算，不替代执行context。
// 返回：完成后原报告及原因；撤销为ErrMapperCacheClearCancelled，异常为ErrMapperCacheClearAbnormal，超时无终态报告并可再次等待。
func (r *MapperCacheClearReservation) Wait(ctx context.Context) (MapperCacheClearReport, error) {
	if r == nil || r.state == nil || ctx == nil {
		return MapperCacheClearReport{}, ErrMapperCacheInvalid
	}
	state := r.state
	select {
	case <-state.done:
	default:
		select {
		case <-state.done:
		case <-ctx.Done():
			return MapperCacheClearReport{}, ctx.Err()
		}
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	return state.report, state.err
}

// String 业务作用：默认诊断不展开票据中的命名空间、原预算或后端引用。
// 参数说明: 无。
// 返回：固定类型摘要。
func (r MapperCacheClearReservation) String() string {
	return "namapper_core.MapperCacheClearReservation"
}

// GoString 业务作用：详细格式化同样保持票据材料和控制引用私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (r MapperCacheClearReservation) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构化日志不遍历延迟清理的原数据和任务预算。
// 参数说明: 无。
// 返回：固定类型摘要。
func (r MapperCacheClearReservation) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
