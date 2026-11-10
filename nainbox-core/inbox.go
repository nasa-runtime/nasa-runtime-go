// Package nainbox_core 定义与业务同事务的Inbox去重裁决、已提交处理结果、持续重投的事务失败和冻结保留窗口。
// 本包不取得连接或持久化标记；同源事务与真实提交证据由具体适配器承担。
package nainbox_core

import (
	"context"
	"errors"
	"strings"
	"unicode/utf8"
)

var (
	ErrInvalid = errors.New("nainbox: invalid identity or outcome")
	ErrStore   = errors.New("nainbox: persistence unconfirmed")
)

// InboxClaim只表达当前事务内的消息标记裁决，不是外层提交或输入确认凭证。
type InboxClaim uint8

const (
	Claimed InboxClaim = iota + 1
	Duplicate
)

// Valid 业务作用：拒绝零值和越界裁决，避免将未知状态作为可确认的重复消息。
// 参数说明: 无。
// 返回：仅Claimed与Duplicate为true。
func (c InboxClaim) Valid() bool {
	return c == Claimed || c == Duplicate
}

// ShouldProcess 业务作用：仅允许首次取得唯一标记的原事务继续执行业务副作用。
// 参数说明: 无。
// 返回：只有Claimed为true；Duplicate须跳过业务，非法值须由调用方拒绝。
func (c InboxClaim) ShouldProcess() bool {
	return c == Claimed
}

// String 业务作用：以固定名称观察事务内裁决，不展开消息身份。
// 参数说明: 无。
// 返回：Claimed、Duplicate或Invalid，不把非法值映射成重复成功。
func (c InboxClaim) String() string {
	switch c {
	case Claimed:
		return "Claimed"
	case Duplicate:
		return "Duplicate"
	default:
		return "Invalid"
	}
}

// GoString 业务作用：详细格式化仍使用有限裁决名称。
// 参数说明: 无。
// 返回：与String一致的安全摘要。
func (c InboxClaim) GoString() string {
	return c.String()
}

// InboxStore只提供已有事务内的claim，不负责开始、提交事务或确认外部输入。
// 适配器必须使唯一标记与后续业务SQL处于同一来源、同一物理事务，只吸收目标消息唯一约束。
type InboxStore interface {
	// Claim 业务作用：在当前同源事务竞争稳定消费命名空间内的消息唯一标记。
	// 参数说明：
	// - ctx：原业务事务context，不得以autocommit或其它池回退。
	// - consumerName：跨副本与重启稳定的消费命名空间，1至128字节。
	// - messageID：来源提供且跨重投不变的消息身份，1至190字节。
	// 返回：首次写入为Claimed，目标标记已存在为Duplicate；其它约束、SQL或事务失败必须返回错误。
	Claim(ctx context.Context, consumerName, messageID string) (InboxClaim, error)
}

// ValidateKey 业务作用：统一MySQL与PostgreSQL消息复合身份的无损字节边界，不改变消费命名空间。
// 参数说明：
// - consumerName：跨副本稳定的原消费命名空间。
// - messageID：来源提供的原消息身份。
// 返回：合法UTF-8、无NUL、无首尾Unicode空白且分别不超过128与190字节时nil；其它返回ErrInvalid。
func ValidateKey(consumerName, messageID string) error {
	if !validKeyPart(consumerName, 128) || !validKeyPart(messageID, 190) {
		return ErrInvalid
	}
	return nil
}

// validKeyPart 业务作用：在适配器读取或写入标记前拒绝可能被改变或无法无损保存的身份。
// 参数说明：
// - value：不做trim或规范化的原始身份。
// - limit：该复合主键分量的最大UTF-8字节数。
// 返回：字段符合边界时true，内部空白、大小写和Unicode字节原样保留。
func validKeyPart(value string, limit int) bool {
	return value != "" && len(value) <= limit && utf8.ValidString(value) && !strings.ContainsRune(value, 0) && strings.TrimSpace(value) == value
}
