package namapper_core

import (
	"context"
	"log/slog"

	"nasa/nalog"
)

var mapperCacheLogger = nalog.For("namapper-core")
var mapperCacheFaults [6]nalog.EventGate

// observeMapperCache 业务作用：按固定原因观察缓存拒绝、同步失败与恢复，不访问任意错误方法或输出缓存材料。
// 参数说明：
// - ctx：原任务元数据，nil仅用于非法输入。
// - completed：本次同步动作是否正常返回，异常退出不能当作成功恢复。
// - err：原阶段原因，不执行Error、Is或Unwrap。
// 返回：容量、关闭、声明及期限WARN，取消INFO，原始失败与异常ERROR；固定六类限频，正常成功仅在失败后记录恢复。
func observeMapperCache(ctx context.Context, completed bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if completed && err == nil {
		for category := range mapperCacheFaults {
			// 关闭是永久门禁，旧调用正常完成不能被记录为重新开放准入。
			if category == 2 {
				continue
			}
			if event := mapperCacheFaults[category].Recovery(); event.Emit {
				mapperCacheLogger.InfoContext(ctx, "Mapper L2 cache recovered", "operation", "cache_recovered", "category", category, "suppressed", event.Suppressed)
			}
		}
		return
	}
	category, level, reason := 4, slog.LevelError, "callback"
	switch err {
	case ErrMapperCacheInvalid, ErrRedisMapperTTLInvalid, ErrRedisMapperFieldTTL, ErrMapperCacheClearUsed:
		category, level, reason = 0, slog.LevelWarn, "invalid"
	case ErrMapperCacheCapacity:
		category, level, reason = 1, slog.LevelWarn, "capacity"
	case ErrMapperCacheClosed:
		category, level, reason = 2, slog.LevelWarn, "closed"
	case context.DeadlineExceeded:
		category, level, reason = 3, slog.LevelWarn, "deadline_exceeded"
	case context.Canceled:
		category, level, reason = 5, slog.LevelInfo, "canceled"
	}
	if !completed {
		category, level, reason = 4, slog.LevelError, "abnormal_exit"
	}
	if event := mapperCacheFaults[category].Failure(); event.Emit {
		mapperCacheLogger.Log(ctx, level, "Mapper L2 cache declined", "operation", "cache_rejected", "reason", reason, "suppressed", event.Suppressed)
	}
}
