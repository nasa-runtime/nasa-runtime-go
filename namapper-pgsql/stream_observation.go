package namapper_pgsql

import (
	"context"
	core "nasa/namapper-core"
)

// observeStream 业务作用：在真实执行已准入后观察完整流范围，失败分类不先于原事务或普通连接的失败保护。
// 参数说明：
// - ctx：已经取得原连接的执行预算，取池等待不计入本范围。
// - category：已冻结的实际执行阶段，硬关闭失败不因取消降级。
// - report：本次局部完成事实位置，仅供外层数据库范围结束后处理慢日志，不进入共享声明状态。
// - action：真实读取、逐行交付和Rows/Stmt关闭，消费通过原scope同步交付。
// 返回：原消费事实与原因，EOF与主动停止单列；只按原context事实记取消，不调用宿主错误的任意方法。
func (s *queryState[T]) observeStream(ctx context.Context, category *int, report *core.MapperStreamReport, action func(context.Context, *core.MapperStreamScope) (StreamResult, error)) (StreamResult, error) {
	result, completed, err := core.ObserveMapperStreamWithReport(ctx, s.client.streams, s.method, func(ctx context.Context, scope *core.MapperStreamScope) (StreamResult, core.MapperStreamOutcome, error) {
		result, err := action(ctx, scope)
		outcome := core.MapperStreamCompleted
		if err == nil {
			if !result.Exhausted {
				outcome = core.MapperStreamStopped
			}
		} else {
			outcome = core.MapperStreamError
			// 正文已经由原控制域保存失败，ctx.Err即使阻塞或异常也不会恢复提交或后续SQL资格。
			if *category != 5 && ctx.Err() != nil {
				outcome = core.MapperStreamCancelled
			}
		}
		return result, outcome, err
	})
	*report = completed
	return result, err
}
