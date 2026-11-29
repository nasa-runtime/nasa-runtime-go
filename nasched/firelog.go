package nasched

import "context"

// FireLog 保存跨节点共享的任务名义触发认领，业务执行结局由 ExecutionRecorder 观察。
type FireLog interface {
	// LastFire 业务作用：读取稳定任务 ID 最近已持久化的认领位置，供正常触发和补偿核对。
	// 参数说明：
	// - ctx：此次读取的取消范围。
	// - task：跨节点共享的稳定任务 ID。
	// 返回：已认领的 Unix 毫秒及存在标志；读取或数据异常时返回错误。
	LastFire(ctx context.Context, task string) (int64, bool, error)

	// TryClaimFire 业务作用：在同一次原子操作内比较原认领并登记本次触发位置。
	// 参数说明：
	// - ctx：一次持久认领的取消范围。
	// - task：原命名空间内跨节点共享的稳定任务 ID。
	// - scheduledAtMS：取得认领后实际保存的名义触发 Unix 毫秒。
	// - staleBeforeMS：允许替换旧认领的严格界线。
	// 返回：原位置缺席或严格小于界线且实际写入确认时为真。调用出错时结果可能未知。
	TryClaimFire(ctx context.Context, task string, scheduledAtMS, staleBeforeMS int64) (bool, error)
}
