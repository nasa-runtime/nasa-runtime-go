package nainbox_pgsql

import (
	"context"
	"errors"

	core "nasa/nainbox-core"
	"nasa/natx"
)

const insertMessage = `INSERT INTO public.inbox_message(consumer_name,message_id,processed_at_ms)
 VALUES($1,$2,FLOOR(EXTRACT(EPOCH FROM clock_timestamp())*1000)::BIGINT)
 ON CONFLICT ON CONSTRAINT inbox_message_pkey DO NOTHING`
const readExactMessage = `SELECT octet_length(consumer_name),octet_length(message_id) FROM public.inbox_message
 WHERE consumer_name=$1 AND message_id=$2 FOR UPDATE`

// claimMessage 业务作用：只吸收目标消息主键冲突，原事务锁定读取精确消息证据后才允许跳过业务。
// 参数说明：
// - ctx：原业务事务SQL预算。
// - conn：标记与业务共用的同源物理事务连接。
// - consumerName：已校验的精确消费命名空间。
// - messageID：来源提供且跨重投稳定的精确消息身份。
// 返回：插入一行为Claimed；目标冲突且锁定读取确认原标记为Duplicate；其它回执、约束或SQL失败拒绝。
func claimMessage(ctx context.Context, conn natx.DBTX, consumerName, messageID string) (core.InboxClaim, error) {
	// 明确唯一约束目标，额外unique、CHECK或连接错误不能变成已消费的消息。
	result, err := conn.ExecContext(ctx, insertMessage, consumerName, messageID)
	if err != nil {
		return 0, err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return 0, err
	}
	if count == 1 {
		return core.Claimed, nil
	}
	if count != 0 {
		return 0, ErrSchema
	}
	var consumerBytes, messageBytes int
	// 目标冲突不替代当前事务证据；精确锁定读同时阻止清理者在本事务完成前删除该标记。
	if err := conn.QueryRowContext(ctx, readExactMessage, consumerName, messageID).Scan(&consumerBytes, &messageBytes); err != nil {
		return 0, errors.Join(ErrDuplicateEvidence, err)
	}
	if consumerBytes != len(consumerName) || messageBytes != len(messageID) {
		return 0, ErrDuplicateEvidence
	}
	return core.Duplicate, nil
}
