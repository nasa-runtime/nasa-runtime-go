package natxsqlite

import (
	"context"

	"nasa/natx"
)

// sqliteAcquireOutcome 业务作用：让原生文件池的已返回事实映射到固定取池结果，避免把业务执行混入统计。
// 参数说明：
// - child：本次实际获得的原物理借用，异常展开时为空。
// - err：原获取终态，只检查已知分类，不调用来源错误的方法。
// 返回：固定取池分类；尚无确切获取终态就展开时归入取消。
func sqliteAcquireOutcome(child *sourceConnection, err error) natx.ConnectionAcquireOutcome {
	switch err {
	case nil:
		if child != nil {
			return natx.ConnectionAcquireOK
		}
		return natx.ConnectionAcquireCancelled
	case ErrDataSourceAcquire, context.DeadlineExceeded:
		return natx.ConnectionAcquireTimeout
	case ErrDataSourceClosed, ErrFileClosed:
		return natx.ConnectionAcquireClosed
	case context.Canceled:
		return natx.ConnectionAcquireCancelled
	default:
		return natx.ConnectionAcquireOther
	}
}
