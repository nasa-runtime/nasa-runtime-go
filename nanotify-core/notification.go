// Package nanotify_core 提供渠道中立的有界离散通知及稳定失败合同，业务自行提供通知微服务适配。
package nanotify_core

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

const MaxNotificationTextCharacters = 128
const MaxNotificationMethodCharacters = 512
const MaxNotificationSQLCharacters = 4096

var ErrInvalid = errors.New("nanotify-core: invalid notification declaration")

// EventKind 限定通知生产端及指标共享的三个离散事件。
type EventKind uint8

const (
	EventSlowSQL EventKind = iota
	EventExecutionError
	EventAcquireTimeout
)

// Severity 表达业务指定的严重程度，零值为warning。
type Severity uint8

const (
	SeverityWarning Severity = iota
	SeverityInfo
	SeverityError
	SeverityCritical
)

// NotificationFields 是构造输入，调用方负责排除凭据、绑定参数和原始错误。
// 文本边界由NewNotification统一建立；它不是渠道JSON协议。
type NotificationFields struct {
	ID               string
	Event            EventKind
	Severity         Severity
	OccurredAtUnixMS uint64
	Service          string
	Instance         string
	Environment      *string
	Cluster          *string
	Driver           string
	Datasource       string
	Operation        string
	Method           *string
	Purpose          *string
	Duration         time.Duration
	Outcome          string
	ErrorKind        *string
	PreparedSQL      *string
	TraceID          *string
	Slow             bool
}

// Notification 以私有不可变状态持有已清理消息，可安全共享给多个只读调用方。
type Notification struct {
	state *notificationState
}

type notificationState struct {
	fields NotificationFields
}

// NotifyReceipt 只表达下游是否受理，消息标识不得包含凭据或原始响应正文。
type NotifyReceipt struct {
	MessageID *string
	Accepted  bool
}

// Notifier 由业务实现通知微服务通信，调用方负责期限、执行隔离和生命周期。
type Notifier interface {
	// Notify 业务作用：把已裁决的有界通知交给业务通知服务，不参与产生事件的数据库事务。
	// 参数说明：
	// - ctx：调用方提供的全部投递预算，适配器必须同步等待其I/O及defer真实退出。
	// - notification：只读有界消息，不包含绑定参数、凭据或原始数据库响应。
	// 返回：业务适配器的受理回执或稳定失败，受理不证明最终收件；结果未知不得声明安全重发，不自行派生失去监督的任务。
	Notify(ctx context.Context, notification Notification) (NotifyReceipt, *NotifyError)
}

// NewNotification 业务作用：在通知跨越异步或渠道边界前冻结文本和可选值，保持固定事件及有界保留内存。
// 参数说明：
// - fields：仅在业务规则命中后形成的输入，调用方不得放入绑定参数、凭据或原始错误；零值事件和严重度为slow_sql及warning。
// 返回：独立只读消息；未知事件或严重度、负时长、实际保留前缀中非法UTF-8拒绝，不调用渠道或保留未截断尾部。
func NewNotification(fields NotificationFields) (Notification, error) {
	if fields.Event > EventAcquireTimeout || fields.Severity > SeverityCritical || fields.Duration < 0 {
		return Notification{}, ErrInvalid
	}
	for _, text := range []*string{
		&fields.ID,
		&fields.Service,
		&fields.Instance,
		&fields.Driver,
		&fields.Datasource,
		&fields.Operation,
		&fields.Outcome,
	} {
		clean, err := BoundedText(*text, MaxNotificationTextCharacters)
		if err != nil {
			return Notification{}, err
		}
		*text = clean
	}
	for _, value := range []struct {
		text  **string
		limit int
	}{
		{
			&fields.Environment,
			MaxNotificationTextCharacters,
		},
		{
			&fields.Cluster,
			MaxNotificationTextCharacters,
		},
		{
			&fields.Purpose,
			MaxNotificationTextCharacters,
		},
		{
			&fields.ErrorKind,
			MaxNotificationTextCharacters,
		},
		{
			&fields.TraceID,
			MaxNotificationTextCharacters,
		},
		{
			&fields.Method,
			MaxNotificationMethodCharacters,
		},
		{
			&fields.PreparedSQL,
			MaxNotificationSQLCharacters,
		},
	} {
		if *value.text == nil {
			continue
		}
		clean, err := BoundedText(**value.text, value.limit)
		if err != nil {
			return Notification{}, err
		}
		*value.text = &clean
	}
	return Notification{state: &notificationState{fields: fields}}, nil
}

// BoundedText 业务作用：按Unicode字符边界限制保留文本并清除控制及方向覆盖字符，避免消息结构注入和大尾部保留。
// 参数说明：
// - text：业务提供的文本，只扫描最多maxCharacters个字符并检查是否存在尾部，不解析SQL或秘密。
// - maxCharacters：0至4096，零交付空文本，超过上限拒绝以保持分配有界。
// 返回：独立UTF-8前缀，控制字符和指定方向字符替为空格，超长以省略号替代末字符；读取到的非法UTF-8拒绝，截断尾部不继续验证。
func BoundedText(text string, maxCharacters int) (string, error) {
	if maxCharacters < 0 || maxCharacters > MaxNotificationSQLCharacters {
		return "", ErrInvalid
	}
	if maxCharacters == 0 {
		return "", nil
	}
	var result strings.Builder
	result.Grow(min(len(text), maxCharacters*utf8.UTFMax))
	last := 0
	for count := 0; count < maxCharacters; count++ {
		if len(text) == 0 {
			return result.String(), nil
		}
		character, size := utf8.DecodeRuneInString(text)
		if character == utf8.RuneError && size == 1 {
			return "", ErrInvalid
		}
		text = text[size:]
		if unicode.IsControl(character) || character >= 0x202a && character <= 0x202e || character >= 0x2066 && character <= 0x2069 {
			character = ' '
		}
		last = result.Len()
		result.WriteRune(character)
	}
	if len(text) != 0 {
		// 只保留已清理的独立前缀，不因截断继续持有或扫描可能很大的原输入尾部。
		return result.String()[:last] + "…", nil
	}
	return result.String(), nil
}

// Fields 业务作用：允许业务渠道显式读取已清理的通知值，避免可选指针被修改后重写共享消息。
// 参数说明: 无。
// 返回：字段值副本及独立可选指针，零值消息拒绝；显式读取内容不得直接写入普通诊断日志。
func (n Notification) Fields() (NotificationFields, error) {
	if n.state == nil {
		return NotificationFields{}, ErrInvalid
	}
	fields := n.state.fields
	for _, value := range []**string{
		&fields.Environment,
		&fields.Cluster,
		&fields.Method,
		&fields.Purpose,
		&fields.ErrorKind,
		&fields.PreparedSQL,
		&fields.TraceID,
	} {
		if *value != nil {
			text := **value
			*value = &text
		}
	}
	return fields, nil
}

// String 业务作用：普通格式化通知时隐藏ID、身份、SQL与正文材料。
// 参数说明: 无。
// 返回：固定类型标识，不展开消息。
func (n Notification) String() string {
	return "nanotify_core.Notification"
}

// GoString 业务作用：详细格式化仍保持通知内容私有。
// 参数说明: 无。
// 返回：与普通格式化一致的固定标识。
func (n Notification) GoString() string {
	return n.String()
}

// LogValue 业务作用：结构化诊断只提供通知类型，不通过slog自动展开消息字段。
// 参数说明: 无。
// 返回：固定字符串值，不调用渠道或访问原始输入。
func (n Notification) LogValue() slog.Value {
	return slog.StringValue(n.String())
}

// String 业务作用：把离散通知事件映射到固定协议与指标标签，不允许业务文本扩张事件域。
// 参数说明: 无。
// 返回：三个稳定snake_case值之一，未知值为invalid且不能构造通知。
func (e EventKind) String() string {
	switch e {
	case EventSlowSQL:
		return "slow_sql"
	case EventExecutionError:
		return "execution_error"
	case EventAcquireTimeout:
		return "acquire_timeout"
	default:
		return "invalid"
	}
}

// String 业务作用：为不同业务渠道交付统一严重程度，不根据错误文本猜测等级。
// 参数说明: 无。
// 返回：info、warning、error或critical，未知值为invalid且不能构造通知。
func (s Severity) String() string {
	switch s {
	case SeverityInfo:
		return "info"
	case SeverityWarning:
		return "warning"
	case SeverityError:
		return "error"
	case SeverityCritical:
		return "critical"
	default:
		return "invalid"
	}
}
