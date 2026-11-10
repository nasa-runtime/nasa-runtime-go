package nalog

import (
	"context"
	"errors"
	"strings"
	"unicode"
	"unicode/utf8"
)

const MaxTaskIDBytes = 128

var ErrInvalidTaskID = errors.New("log task identity invalid")

type taskIDKey struct{}
type taskIdentity struct {
	value string
}

// WithTaskID 业务作用：为显式传递的日志context冻结有界业务任务标识，不读取或命名goroutine。
// 参数说明：
// - ctx：保留取消、期限和其它值的原context。
// - taskID：最多128字节的UTF-8任务标识，无控制字符、方括号或首尾空白；空串或精确unnamed清除继承标识。
// 返回：带不可变标识的子context；nil原context返回ErrLogContext，非法标识返回ErrInvalidTaskID，不裁剪或改写业务身份。
func WithTaskID(ctx context.Context, taskID string) (context.Context, error) {
	if ctx == nil {
		return nil, ErrLogContext
	}
	if len(taskID) > MaxTaskIDBytes || !utf8.ValidString(taskID) || strings.ContainsFunc(taskID, unicode.IsControl) || strings.ContainsAny(taskID, "[]") || strings.TrimSpace(taskID) != taskID {
		// 任务栏属于日志记录结构，不能让控制字符或边界字符伪造新的记录或来源栏位。
		return nil, ErrInvalidTaskID
	}
	if taskID == "unnamed" {
		taskID = ""
	}
	return context.WithValue(ctx, taskIDKey{}, taskIdentity{value: strings.Clone(taskID)}), nil
}

// TaskID 业务作用：读取显式冻结的日志任务标识，缺少标识时不生成伪造的线程或协程名称。
// 参数说明：
// - ctx：日志事件实际传入的context，可以已经取消。
// 返回：有效标识与true；nil、未设置或已清除为false，不扫描任意字符串键或推断运行时身份。
func TaskID(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	identity, ok := ctx.Value(taskIDKey{}).(taskIdentity)
	return identity.value, ok && identity.value != ""
}

// String 业务作用：避免context的普通格式化代替显式日志事件展开任务身份。
// 参数说明: 无。
// 返回：固定元数据类型摘要，授权读取使用TaskID。
func (identity taskIdentity) String() string {
	return "nalog.taskIdentity"
}

// GoString 业务作用：详细格式化同样不展开context中的任务标识。
// 参数说明: 无。
// 返回：固定元数据类型摘要。
func (identity taskIdentity) GoString() string {
	return identity.String()
}
