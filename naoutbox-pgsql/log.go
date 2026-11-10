package naoutbox_pgsql

import (
	"errors"

	"nasa/nalog"
)

var (
	outboxLogger      = nalog.For("naoutbox-pgsql")
	configurationGate nalog.EventGate
)

type appendFailure struct {
	cause    error
	canceled bool
}

// observeConfiguration 业务作用：通过固定来源观察启动参数拒绝及后续有效准备，不保留任意连接材料。
// 参数说明：
// - valid：本次是否完成有效构造。
// 返回：非法配置有限ERROR，后续准备完成INFO恢复。
func observeConfiguration(valid bool) {
	if valid {
		if event := configurationGate.Recovery(); event.Emit {
			outboxLogger.Info("PostgreSQL outbox configuration accepted", "operation", "configuration_recovered", "suppressed", event.Suppressed)
		}
	} else if event := configurationGate.Failure(); event.Emit {
		outboxLogger.Error("PostgreSQL outbox configuration declined", "operation", "configuration_reject", "suppressed", event.Suppressed)
	}
}

// failure 业务作用：保留原数据库和事务证据，同时保证默认错误摘要不包含业务材料。
// 参数说明：
// - cause：实际来源运行或写入失败。
// 返回：固定ErrBackend分类及可显式展开的原cause。
func failure(cause error) error {
	return &appendFailure{cause: cause}
}

// Error 业务作用：阻止驱动错误正文进入默认业务日志或客户端错误。
// 参数说明: 无。
// 返回：固定未确认摘要。
func (e *appendFailure) Error() string {
	return ErrBackend.Error()
}

// Unwrap 业务作用：向授权宿主保留原提交、回滚和驱动证据。
// 参数说明: 无。
// 返回：原cause；空值为nil。
func (e *appendFailure) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

// Is 业务作用：让调用方识别固定后端分类，不解析原错误文本。
// 参数说明：
// - target：待比较的分类。
// 返回：target为ErrBackend时true，其它原因由标准错误链继续匹配。
func (e *appendFailure) Is(target error) bool {
	return target == ErrBackend
}

// GoString 业务作用：详细格式化同样不展开原驱动或事件材料。
// 参数说明: 无。
// 返回：固定未确认摘要。
func (e appendFailure) GoString() string {
	return ErrBackend.Error()
}

// observe 业务作用：以固定来源观察容量、拒绝和实际确认，不让日志I/O占用控制锁。
// 参数说明：
// - err：保留原错误链的追加结果。
// 返回：容量有限WARN，失败有限ERROR，后续成功INFO恢复且正常DEBUG；不输出SQL、身份、正文或原错误。
func (s *appendState) observe(err error) {
	if errors.Is(err, ErrQuotaExceeded) {
		if event := s.quotaRejectGate.Failure(); event.Emit {
			outboxLogger.Warn("PostgreSQL tenant quota reservation declined", "operation", "quota_reservation_reject", "suppressed", event.Suppressed)
		}
		return
	}
	if err == nil {
		for i := range s.faults {
			if event := s.faults[i].Recovery(); event.Emit {
				outboxLogger.Info("PostgreSQL outbox append recovered", "operation", "recovered", "category", i, "suppressed", event.Suppressed)
			}
		}
		outboxLogger.Debug("PostgreSQL outbox append completed", "operation", "append")
		return
	}
	category := 0
	if cause, ok := err.(*appendFailure); ok && cause != nil && cause.canceled {
		category = 2
	} else if errors.Is(err, ErrCapacity) {
		category = 1
	}
	if event := s.faults[category].Failure(); event.Emit {
		if category == 1 {
			outboxLogger.Warn("PostgreSQL outbox capacity declined", "operation", "reject", "category", category, "suppressed", event.Suppressed)
		} else if category == 2 {
			outboxLogger.Info("PostgreSQL outbox append canceled before execution", "operation", "reject", "category", category, "suppressed", event.Suppressed)
		} else {
			outboxLogger.Error("PostgreSQL outbox append unconfirmed", "operation", "reject", "category", category, "suppressed", event.Suppressed)
		}
	}
}
