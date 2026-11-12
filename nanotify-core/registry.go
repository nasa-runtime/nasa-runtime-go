package nanotify_core

import (
	"context"
	"errors"
	"reflect"
	"sync/atomic"
)

const DefaultProviderID = "default"

var ErrAlreadyInitialized = errors.New("notification implementation is already initialized")

var processNotifier atomic.Pointer[notifierBinding]

type notifierBinding struct {
	provider Notifier
}

// Init 业务作用：由业务主动一次发布进程通知实现，避免在途请求或重试改投另一服务。
// 参数说明：
// - provider：业务拥有的共享通知实现，必须自行支持并发调用，不允许空接口或类型化nil。
// 返回：首次安装成功；重复安装保持原实现并返回ErrAlreadyInitialized，非法实现返回ErrInvalid；不创建客户端或转移关闭权。
func Init(provider Notifier) error {
	if nilNotifier(provider) {
		observeRegistryFailure(0)
		return ErrInvalid
	}
	// 永久发布先于日志I/O，重复安装者无法替换原实现，日志阻塞也不隐藏已生效的权威。
	if !processNotifier.CompareAndSwap(nil, &notifierBinding{provider: provider}) {
		observeRegistryFailure(1)
		return ErrAlreadyInitialized
	}
	observeRegistryInstalled()
	return nil
}

// Get 业务作用：只读取已发布的进程通知能力，不触发惰性初始化或外部I/O。
// 参数说明: 无。
// 返回：已安装的共享实现，未安装为nil；调用方不得据此替换实现或关闭业务拥有的客户端。
func Get() Notifier {
	binding := processNotifier.Load()
	if binding == nil {
		return nil
	}
	return binding.provider
}

// Notify 业务作用：有进程实现时直接同步调用，没有实现时忽略已裁决消息，不改变产生事件的SQL事实。
// 参数说明：
// - ctx：业务直接调用的原始期限与任务身份，适配器自行响应取消并等待真实I/O退出。
// - notification：已构造的只读有界消息，不允许零值。
// 返回：未安装为nil回执与nil错误；已安装交付独立回执或原稳定失败。未受理回执保持false，panic/Goexit原样展开，不隐式排队、重试、超时隔离或派生任务。
func Notify(ctx context.Context, notification Notification) (*NotifyReceipt, error) {
	provider := Get()
	if ctx == nil || notification.state == nil {
		observeDirectFailure(ctx, 9)
		return nil, ErrInvalid
	}
	if provider == nil {
		return nil, nil
	}
	returned := false
	defer func() {
		if !returned {
			// 原异常先完成适配器defer，随后才观察固定异常分类，不能据取消提前宣称投递已退出。
			observeDirectFailure(ctx, 8)
		}
	}()
	receipt, err := provider.Notify(ctx, notification)
	returned = true
	if err != nil {
		observeDirectFailure(ctx, int(err.Kind()))
		return nil, err
	}
	if receipt.MessageID != nil {
		id := *receipt.MessageID
		receipt.MessageID = &id
	}
	if receipt.Accepted {
		observeDirectAccepted(ctx)
	} else {
		observeDirectFailure(ctx, 7)
	}
	return &receipt, nil
}

// nilNotifier 业务作用：在发布永久通知能力前拒绝可空动态值，避免后续调用空实现。
// 参数说明：
// - provider：待发布的业务实现，不调用其方法或格式化行为。
// 返回：空接口或可空动态值为nil时true，不访问实现内部状态。
func nilNotifier(provider Notifier) bool {
	if provider == nil {
		return true
	}
	value := reflect.ValueOf(provider)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return value.IsNil()
	default:
		return false
	}
}
