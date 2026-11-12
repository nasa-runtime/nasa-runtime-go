package namapper_core

import "context"

const MaxMapperCacheClearNamespaces = 1024
const MaxMapperCacheClearBytes = 4 << 20

// MapperCacheClearReport 只统计实际同步命名空间清理；Confirmed包含后端确认缺失，不代表实际删除了同样数量的键。
type MapperCacheClearReport struct {
	Requested   int
	Attempted   int
	Confirmed   int
	Failed      int
	Skipped     int
	Interrupted bool
}

// ClearKeys 业务作用：在一次原准入内尽力清理完整有界目标列表，单目标失败仍继续后续目标并保留首个原错误。
// 参数说明：
// - ctx：整批原预算；取消只停止尚未开始的目标，不能提前释放正在执行的SDK、defer或诊断。
// - keys：调用方完整授权且在复制期间稳定的命名空间，最多1024项、累计4MiB，各项非空且满足原MaxKeyBytes；重复项逐次计量并按输入顺序调用。
// 返回：完整确认时报告与nil，否则保留实际attempt、确认、失败及跳过量和首个原原因；已接纳批次可在StopAdmission后完成，不自动回滚、重试、登记AfterCommit或提供回填栅栏。
func (c *SingleFlightMapperL2Cache) ClearKeys(ctx context.Context, keys []string) (report MapperCacheClearReport, err error) {
	if c == nil || c.state == nil || ctx == nil {
		observeMapperCache(ctx, true, ErrMapperCacheInvalid)
		return report, ErrMapperCacheInvalid
	}
	state := c.state
	if len(keys) > MaxMapperCacheClearNamespaces {
		observeMapperCache(ctx, true, ErrMapperCacheCapacity)
		return report, ErrMapperCacheCapacity
	}
	remaining := MaxMapperCacheClearBytes
	for _, key := range keys {
		if key == "" {
			observeMapperCache(ctx, true, ErrMapperCacheInvalid)
			return report, ErrMapperCacheInvalid
		}
		if len(key) > state.config.MaxKeyBytes || len(key) > remaining {
			observeMapperCache(ctx, true, ErrMapperCacheCapacity)
			return report, ErrMapperCacheCapacity
		}
		remaining -= len(key)
	}
	// 全批预检并复制先于任何宿主context或后端回调，非法后项不能留下已经清掉的半批目标。
	targets := append([]string(nil), keys...)
	report.Requested, report.Skipped = len(targets), len(targets)
	if interrupted, cause := state.admit(ctx); cause != nil {
		report.Interrupted = interrupted
		return report, cause
	}
	defer state.leave()
	completed := false
	defer func() {
		report.Skipped = report.Requested - report.Attempted
		observeMapperCache(ctx, completed, err)
	}()
	for _, key := range targets {
		if cause := ctx.Err(); cause != nil {
			report.Interrupted = true
			if err == nil {
				err = cause
			}
			break
		}
		report.Attempted++
		cause := state.config.Inner.ClearKey(ctx, key)
		if cause == nil {
			report.Confirmed++
		} else {
			report.Failed++
			if err == nil {
				err = cause
			}
		}
		// SDK确认仍是事实；随后预算失效只停止余项，不能把已经确认的删除改成从未尝试。
		if cause := ctx.Err(); cause != nil {
			report.Interrupted = true
			if err == nil {
				err = cause
			}
			break
		}
	}
	completed = true
	return report, err
}
