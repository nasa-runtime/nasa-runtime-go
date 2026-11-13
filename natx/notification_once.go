package natx

import (
	"context"
	"reflect"

	"nasa/nalog"
)

var notificationRegistrationFaults [3]nalog.EventGate

// AfterCommitOnce 业务作用：以稳定所有者指针在同一物理事务中只登记一次通知，重复调用复用首次回调及结果。
// 参数说明：
// - ctx：当前活跃事务传播的context。
// - key：非nil且指向非零大小对象的稳定指针，表示同一个完整动作，不接受事件字符串或指针地址数字。
// - callback：首次登记后保留的通知，收到原外层context；同key后续回调不会替换或执行。
// 返回：同key交付同一个通知状态，提交确认后按首次登记顺序执行；非法参数或新key容量不足使已有事务只能回滚。
func AfterCommitOnce(ctx context.Context, key any, callback func(context.Context) error) (notification *Notification, err error) {
	err = ErrInterrupted
	defer func() {
		observeNotificationRegistration(err)
	}()
	return registerNotification(ctx, key, callback, true)
}

// registerNotification 业务作用：在事务门禁内共用通知预算，先识别同key再裁决新增容量，禁止在封闭作用域重新登记。
// 参数说明：
// - ctx：原事务context，可为nil。
// - key：只登记一次入口的稳定指针，普通入口为nil。
// - callback：待登记的同步通知。
// - once：是否要求合法指针及首次登记复用。
// 返回：原通知或新通知；无事务、封闭、非法参数及容量不足拒绝，不执行callback或取池。
func registerNotification(ctx context.Context, key any, callback func(context.Context) error, once bool) (*Notification, error) {
	if ctx == nil {
		return nil, ErrInvalidCall
	}
	// 不同后端的原域必须先受保护，不能静默退回独立池或事务。
	if cause := rejectForeignSQLContext(ctx); cause != nil {
		return nil, cause
	}
	if connection := fromConnection(ctx); connection != nil {
		return nil, connection.refuse(ErrConnectionInScope)
	}
	if session := fromSession(ctx); session != nil {
		// 会话事务不拥有REQUIRED通知账本，拒绝同时撤销原作用域，防止静默遗漏提交后意图。
		return nil, session.refuse(ErrSessionInScope)
	}
	state := fromCtx(ctx)
	if state == nil {
		return nil, ErrNoTx
	}
	valid := callback != nil && (!once || validNotificationKey(key))
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.closed {
		// 旧context不能凭重复key取得已经结束事务的新登记资格。
		return nil, ErrTxClosed
	}
	if !valid {
		// 无效通知意图不能与业务部分提交；不保留原key或回调材料，错误先于锁外诊断生效。
		if state.cause == nil {
			state.cause = ErrInvalidCall
		}
		return nil, ErrInvalidCall
	}
	if once {
		for _, notification := range state.notifications {
			if notification.key == key {
				return &Notification{state: notification}, nil
			}
		}
	}
	if len(state.notifications) >= MaxAfterCommitCallbacks {
		// 同key不消耗新增额度；只有新的动作超限才拒绝，已登记集合不能随业务部分提交。
		if state.cause == nil {
			state.cause = ErrCallbackLimit
		}
		return nil, ErrCallbackLimit
	}
	notification := &notificationState{
		callback: callback,
		key:      key,
		done:     make(chan struct{}),
	}
	state.notifications = append(state.notifications, notification)
	return &Notification{state: notification}, nil
}

// validNotificationKey 业务作用：只接受可安全比较的所有者指针，避免零大小对象地址合并或任意错误方法参与去重。
// 参数说明：
// - key：调用方给出的动作所有者身份。
// 返回：指向非零大小对象的非nil普通指针为true，不读取对象内容或格式化身份。
func validNotificationKey(key any) bool {
	if key == nil {
		return false
	}
	value := reflect.ValueOf(key)
	return value.Kind() == reflect.Pointer && !value.IsNil() && value.Type().Elem().Size() > 0
}

// observeNotificationRegistration 业务作用：在事务控制锁外观察去重登记的有界失败与恢复，不按key建立诊断状态。
// 参数说明：
// - cause：登记阶段固定错误，不包含回调执行结果。
// 返回：非法参数ERROR、作用域或容量拒绝WARN，后续有效登记INFO恢复；不输出key、回调或原材料。
func observeNotificationRegistration(cause error) {
	if cause == nil {
		for i := range notificationRegistrationFaults {
			if event := notificationRegistrationFaults[i].Recovery(); event.Emit {
				transactionLogger.Info("after-commit registration recovered", "operation", "notification_registration_recovered", "category", i, "suppressed", event.Suppressed)
			}
		}
		transactionLogger.Debug("after-commit registration accepted", "operation", "notification_registration")
		return
	}
	category := 0
	if cause == ErrNoTx || cause == ErrTxClosed {
		category = 1
	} else if cause == ErrCallbackLimit {
		category = 2
	}
	if event := notificationRegistrationFaults[category].Failure(); event.Emit {
		if category == 0 {
			transactionLogger.Error("after-commit registration declined", "operation", "notification_registration_reject", "category", category, "suppressed", event.Suppressed)
		} else {
			transactionLogger.Warn("after-commit registration declined", "operation", "notification_registration_reject", "category", category, "suppressed", event.Suppressed)
		}
	}
}
