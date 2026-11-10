package nainbox_mysql

import (
	"context"
	"errors"
	"strings"

	"github.com/go-sql-driver/mysql"
	core "nasa/nainbox-core"
	"nasa/natx"
)

const insertMessage = `INSERT INTO inbox_message(consumer_name,message_id,processed_at) VALUES(?,?,CURRENT_TIMESTAMP(6))`
const readExactMessage = `SELECT OCTET_LENGTH(consumer_name),OCTET_LENGTH(message_id) FROM inbox_message
 WHERE BINARY consumer_name=BINARY ? AND BINARY message_id=BINARY ? FOR UPDATE`

// targetPrimaryConflict 业务作用：仅识别原生MySQL的1062与封闭目标主键后缀，拒绝其它约束或伪造的普通错误文本。
// 参数说明：
// - cause：本次INSERT直接交付的驱动错误，不接受任意业务错误链。
// 返回：结构化错误号与PRIMARY或inbox_message.PRIMARY后缀同时匹配为true；还须锁定读取验证原消息标记。
func targetPrimaryConflict(cause error) bool {
	native, ok := cause.(*mysql.MySQLError)
	if !ok || native == nil || native.Number != 1062 {
		return false
	}
	index := strings.LastIndex(native.Message, " for key ")
	if index < 0 {
		return false
	}
	suffix := strings.TrimSuffix(native.Message[index+len(" for key "):], ".")
	return suffix == "'PRIMARY'" || suffix == "`PRIMARY`" || suffix == "'inbox_message.PRIMARY'" || suffix == "`inbox_message.PRIMARY`"
}

// claimMessage 业务作用：让唯一标记与原事务共同进退，重复只在目标主键及当前精确消息证据同时成立时吸收。
// 参数说明：
// - ctx：原事务SQL预算。
// - conn：业务共用的原事务连接。
// - consumerName：已校验的精确消费命名空间。
// - messageID：已校验的精确来源消息身份。
// 返回：恰好插入一行为Claimed，目标重复且锁定读取确认原身份为Duplicate，其它结果保留失败。
func claimMessage(ctx context.Context, conn natx.DBTX, consumerName, messageID string) (core.InboxClaim, error) {
	result, err := conn.ExecContext(ctx, insertMessage, consumerName, messageID)
	if err == nil {
		count, cause := result.RowsAffected()
		if cause != nil {
			return 0, cause
		}
		if count != 1 {
			return 0, ErrSchema
		}
		return core.Claimed, nil
	}
	if !targetPrimaryConflict(err) {
		// 非目标唯一约束、SQL或连接失败不能变成跳过业务并确认输入的重复裁决。
		return 0, err
	}
	var consumerBytes, messageBytes int
	// 当前锁定读不使用REPEATABLE READ旧快照，避免并发已提交标记不可见或宽松比较造成错误去重。
	if cause := conn.QueryRowContext(ctx, readExactMessage, consumerName, messageID).Scan(&consumerBytes, &messageBytes); cause != nil {
		return 0, errors.Join(ErrDuplicateEvidence, err, cause)
	}
	if consumerBytes != len(consumerName) || messageBytes != len(messageID) {
		return 0, errors.Join(ErrDuplicateEvidence, err)
	}
	return core.Duplicate, nil
}
