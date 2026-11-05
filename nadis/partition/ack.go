package partition

import (
	"context"
	"time"
)

// waitForHolder 业务作用: 在当前任期内等待正面的持锁证据，证据暂缺时停止业务推进。
// 参数说明:
//   - ctx: 任期撤销信号。
//   - lockFull: 需要复验的完整锁键。
//   - holder: 当前任期的持有者身份。
//
// 返回: 确认持有返回 holdHeld；明确失权或取消返回 holdLost；查询失败时退避等待，保留批次责任。
func (c *PollCoordinator) waitForHolder(ctx context.Context, lockFull, holder string) holdStatus {
	for {
		// 撤销先于下一次持有复验，防止取消后重新开放业务或确认入口。
		if ctx.Err() != nil {
			return holdLost
		}
		status := holdsStatus(ctx, c.client, lockFull, holder)
		if status != holdUnknown {
			return status
		}
		// 网络错误无法证明失权，也无法授予执行权；保留现有成功事实，等待下一次证据。
		if !waitAckBackoff(ctx, 100*time.Millisecond) {
			return holdLost
		}
	}
}

// commitAcknowledgements 业务作用: 持续推进本批成功 ID 的确认责任，不把 ACK 未知转成业务失败。
// 参数说明:
//   - ctx: 当前 worker 任期；普通协调停止期间仍允许已受理责任收尾。
//   - p: 消息所属物理分区。
//   - stamp: 当前任期的 fencing 凭据。
//   - holder: 锁持有者身份。
//   - lockFull: 完整锁键。
//   - ids: 已完成业务或可直接清理的消息 ID，调用期间保持不变。
//
// 返回: ACK 完成返回 ackOK；取消或明确失权返回 ackLost，消息可能仍在 PEL；其余失败继续退避确认。
// 本函数与成功 ID 列表共用批次额度，确认等待不额外申请容量，也不调用 handler 或递增投递次数。
func (c *PollCoordinator) commitAcknowledgements(
	ctx context.Context,
	p uint32,
	stamp *fencingStamp,
	holder, lockFull string,
	ids []string,
) ackResult {
	for {
		if ctx.Err() != nil {
			return ackLost
		}
		result := c.ackWithRetry(ctx, p, stamp, holder, lockFull, ids)
		if result != ackFailed {
			return result
		}
		// 成功事实已固定，发送结果未知只能继续确认；回到业务重投会重复已经完成的副作用。
		if !waitAckBackoff(ctx, 500*time.Millisecond) {
			return ackLost
		}
	}
}

// waitAckBackoff 业务作用: 约束确认与持有复验的重试频率，并及时响应任期撤销。
// 参数说明:
//   - ctx: 当前任期取消信号。
//   - delay: 下一次尝试前的等待时间。
//
// 返回: 等待完成且任期未撤销返回 true；取消返回 false，不发起下一次远端动作。
func waitAckBackoff(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return ctx.Err() == nil
	}
}
