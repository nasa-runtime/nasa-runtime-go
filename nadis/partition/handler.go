package partition

import (
	"context"
	"time"
)

// invokeHandler 业务作用: 在桶执行期限内收集业务结果，并保持调用责任直到 handler 真正退出。
// 参数说明:
//   - ctx: 分区任期的取消信号；取消后不得开启新的 handler。
//   - timeout: 单桶协作执行期限；非正值表示只使用父级期限。
//   - handler: 返回失败消息 ID 子集的业务回调，不得派生未等待的副作用任务。
//   - items: 本次交付的消息；ID 在调用前冻结，回调不得保留或并发修改输入。
//
// 返回: 正常完成时返回有效失败子集；超时、取消、panic、Goexit 或非法结果使整桶失败。
// 函数始终等待回调及其 defer 退出，不因期限到达提前释放容量或允许下一次业务重投。
func invokeHandler(ctx context.Context, timeout time.Duration, handler Handler, items []HandlerItem) []string {
	ids := make([]string, len(items))
	allowed := make(map[string]struct{}, len(items))
	for index, item := range items {
		ids[index] = item.ID
		allowed[item.ID] = struct{}{}
	}
	// 父级撤销代表该任期已停止业务准入，即使工作已进入 mailbox 也不能再调用业务。
	if ctx.Err() != nil {
		return ids
	}
	var execution context.Context
	var cancel context.CancelFunc
	if timeout > 0 {
		execution, cancel = context.WithTimeout(ctx, timeout)
	} else {
		execution, cancel = context.WithCancel(ctx)
	}
	defer cancel()

	var failed []string
	done := make(chan struct{})
	go func() {
		returned := false
		defer func() {
			// Goexit 也会执行 defer；只有正常返回且未过期的结果才能取得 ACK 资格。
			_ = recover()
			deadline, hasDeadline := execution.Deadline()
			if !returned || execution.Err() != nil || (hasDeadline && !time.Now().Before(deadline)) {
				failed = ids
			}
			close(done)
		}()
		if execution.Err() != nil {
			return
		}
		result := handler(execution, items)
		for _, id := range result {
			if _, ok := allowed[id]; !ok {
				// 未知 ID 不能当成空失败子集，否则协议错误会导致全部消息被确认。
				return
			}
		}
		failed = append([]string(nil), result...)
		returned = true
	}()
	// 取消只请求业务收尾；真实退出前仍占用批次额度，也阻止同分区下一批进入。
	<-done
	return failed
}
