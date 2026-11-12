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
	state, targets, err := c.prepareClear(ctx, keys)
	if err != nil {
		return report, err
	}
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
	err = state.clearBatch(ctx, targets, &report)
	completed = true
	return report, err
}

// prepareClear 业务作用：在宿主回调前冻结原owner和整批命名空间，任何非法后项都不能留下部分删除。
// 参数说明：
// - ctx：原调用预算，非nil后才允许记录任务关联诊断。
// - keys：复制期间稳定的完整授权目标，重复项同样计费。
// 返回：原私有状态与独立有界列表；失败不取得调用责任或接触后端。
func (c *SingleFlightMapperL2Cache) prepareClear(ctx context.Context, keys []string) (*singleFlightMapperCacheState, []string, error) {
	if c == nil || c.state == nil || ctx == nil {
		observeMapperCache(ctx, true, ErrMapperCacheInvalid)
		return nil, nil, ErrMapperCacheInvalid
	}
	state := c.state
	if len(keys) > MaxMapperCacheClearNamespaces {
		observeMapperCache(ctx, true, ErrMapperCacheCapacity)
		return nil, nil, ErrMapperCacheCapacity
	}
	remaining := MaxMapperCacheClearBytes
	for _, key := range keys {
		if key == "" {
			observeMapperCache(ctx, true, ErrMapperCacheInvalid)
			return nil, nil, ErrMapperCacheInvalid
		}
		if len(key) > state.config.MaxKeyBytes || len(key) > remaining {
			observeMapperCache(ctx, true, ErrMapperCacheCapacity)
			return nil, nil, ErrMapperCacheCapacity
		}
		remaining -= len(key)
	}
	// 全批预检并复制先于任何宿主context或后端回调，非法后项不能留下已经清掉的半批目标。
	return state, append([]string(nil), keys...), nil
}

// clearBatch 业务作用：在已取得的原调用责任内尽力清理，保留首个错误并在原预算失效时停止未开始目标。
// 参数说明：
// - ctx：整批执行的原预算。
// - targets：入口冻结且已完整预检的目标列表。
// - report：本次调用独占的真实计数，SDK异常退出也保留已尝试事实。
// 返回：首个原错误或原取消，不重取owner准入，不回滚或重试已经执行的目标。
func (state *singleFlightMapperCacheState) clearBatch(ctx context.Context, targets []string, report *MapperCacheClearReport) (err error) {
	for _, key := range targets {
		if cause := ctx.Err(); cause != nil {
			report.Interrupted = true
			if err == nil {
				err = cause
			}
			break
		}
		if cause := state.clearOne(ctx, key, report); cause != nil && err == nil {
			err = cause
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
	return err
}

// clearOne 业务作用：只统计一个真实后端清理，异常退出属于已尝试但未确认，不能被记作未开始。
// 参数说明：
// - ctx：原执行预算。
// - key：已预检的原命名空间。
// - report：本次独占计数，不发布命名空间材料。
// 返回：后端原错误，正常缺失计确认；panic及Goexit保持原语义并计未确认失败。
func (state *singleFlightMapperCacheState) clearOne(ctx context.Context, key string, report *MapperCacheClearReport) (err error) {
	report.Attempted++
	completed := false
	defer func() {
		if !completed {
			report.Failed++
		}
	}()
	err = state.config.Inner.ClearKey(ctx, key)
	if err == nil {
		report.Confirmed++
	} else {
		report.Failed++
	}
	completed = true
	return err
}
