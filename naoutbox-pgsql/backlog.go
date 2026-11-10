package naoutbox_pgsql

import (
	"context"
	"errors"
	"strings"
	"unicode/utf8"

	"nasa/naoutbox-core"
	"nasa/natx"
)

var (
	ErrBacklogUnavailable = errors.New("naoutbox-pgsql: backlog observation unavailable")
	ErrBacklogCorrupt     = errors.New("naoutbox-pgsql: invalid backlog observation")
)

const pendingCount = `SELECT COUNT(*) FROM public.outbox_event WHERE NOT dispatched AND NOT dead`
const pendingCountChannel = `SELECT COUNT(*) FROM public.outbox_event WHERE channel COLLATE "C"=$1 AND NOT dispatched AND NOT dead`
const deadCount = `SELECT COUNT(*) FROM public.outbox_event WHERE dead`
const oldestPendingAge = `SELECT COALESCE(GREATEST(FLOOR(EXTRACT(EPOCH FROM clock_timestamp())*1000)::BIGINT-MIN(created_at_ms),0),0)
 FROM public.outbox_event WHERE NOT dispatched AND NOT dead AND event_type=$1`

type backlogFailure struct {
	cause error
}

// PendingCount 业务作用：从固定来源读取当前可投递且非死信的持久积压，不依赖进程内批次。
// 参数说明：
// - ctx：原读取预算或活跃同源事务context。
// 返回：当前事务可见的非负数量；读取、提交或来源失败返回零值及原证据，不表示积压为空。
func (o *PostgreSQLOutbox) PendingCount(ctx context.Context) (uint64, error) {
	return o.readBacklog(ctx, pendingCount)
}

// PendingCountChannel 业务作用：从原固定来源按C字节比较读取单lane持久待投数，不借计数取得发布权威。
// 参数说明：
// - ctx：原读取预算或活跃同源事务context。
// - channel：符合核心名称边界的精确lane，不支持通配或归一化。
// 返回：当前事务可见的非负数量，无匹配为0；参数、读取、提交或来源失败保留错误，不解释为空积压。
func (o *PostgreSQLOutbox) PendingCountChannel(ctx context.Context, channel string) (uint64, error) {
	if !naoutbox_core.ValidChannelName(channel) {
		cause := reject(ctx, ErrInvalid)
		if o != nil && o.state != nil {
			o.state.observeBacklog(ErrInvalid, 0)
		}
		return 0, cause
	}
	return o.readBacklog(ctx, pendingCountChannel, channel)
}

// DeadCount 业务作用：观察固定来源持久死信集合，不改变预算、投递状态或保留期。
// 参数说明：
// - ctx：原读取预算或活跃同源事务context。
// 返回：当前事务可见的非负死信数；失败返回零值及错误，不授权回放或删除。
func (o *PostgreSQLOutbox) DeadCount(ctx context.Context) (uint64, error) {
	return o.readBacklog(ctx, deadCount)
}

// OldestPendingAgeMS 业务作用：按字节精确事件类型计算最老待投事件年龄，避免排序规则合并大小写或尾空格。
// 参数说明：
// - ctx：原读取预算或活跃同源事务context。
// - eventType：1至128字节的合法UTF-8合同名，不含NUL，不从payload推断。
// 返回：数据库时钟计算的非负毫秒数，无匹配或未来时刻为0；参数、读取或来源失败保留错误。
func (o *PostgreSQLOutbox) OldestPendingAgeMS(ctx context.Context, eventType string) (uint64, error) {
	if eventType == "" || len(eventType) > 128 || !utf8.ValidString(eventType) || strings.ContainsRune(eventType, 0) {
		cause := reject(ctx, ErrInvalid)
		if o != nil && o.state != nil {
			o.state.observeBacklog(ErrInvalid, 0)
		}
		return 0, cause
	}
	return o.readBacklog(ctx, oldestPendingAge, eventType)
}

// readBacklog 业务作用：用原来源和共享操作额度同步读取固定聚合，实际事务及日志退出前不归还责任。
// 参数说明：
// - ctx：原同源事务或独立读取预算。
// - query：本包固定的计数或年龄语句，不接受宿主SQL。
// - args：固定语句参数，不进入诊断。
// 返回：非负数据库聚合值；任何失败均交付零值和安全错误，不回退到独立池或续期。
func (o *PostgreSQLOutbox) readBacklog(ctx context.Context, query string, args ...any) (value uint64, err error) {
	if o == nil || o.state == nil {
		return 0, ErrInvalid
	}
	s := o.state
	accepted, category := false, 0
	err = ErrBacklogUnavailable
	defer func() {
		if accepted {
			defer s.active.Add(-1)
		}
		s.observeBacklog(err, category)
	}()
	if ctx == nil {
		return 0, ErrInvalid
	}
	if cause := ctx.Err(); cause != nil {
		category = 2
		return 0, &backlogFailure{cause: reject(ctx, cause)}
	}
	if s.source.Identity() != s.identity {
		return 0, &backlogFailure{cause: reject(ctx, ErrInvalid)}
	}
	for {
		active := s.active.Load()
		if active >= int64(s.limit) {
			category = 1
			return 0, &backlogFailure{cause: reject(ctx, ErrCapacity)}
		}
		if s.active.CompareAndSwap(active, active+1) {
			accepted = true
			break
		}
	}
	var observed int64
	cause := s.source.Run(ctx, func(txCtx context.Context) error {
		conn, err := s.source.Conn(txCtx)
		if err != nil {
			return err
		}
		if err := conn.QueryRowContext(txCtx, query, args...).Scan(&observed); err != nil {
			return err
		}
		if observed < 0 {
			return ErrBacklogCorrupt
		}
		return nil
	})
	if cause != nil {
		if cause == natx.ErrCapacity || cause == natx.ErrSourceClosed {
			category = 1
		}
		return 0, &backlogFailure{cause: reject(ctx, cause)}
	}
	return uint64(observed), nil
}

// Error 业务作用：防止默认积压诊断展开原SQL、连接或事件合同材料。
// 参数说明: 无。
// 返回：固定读取不可用摘要。
func (e *backlogFailure) Error() string {
	return ErrBacklogUnavailable.Error()
}

// Unwrap 业务作用：向授权宿主保留原读取、事务及关闭证据，不自动输出原材料。
// 参数说明: 无。
// 返回：原cause，空错误为nil。
func (e *backlogFailure) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

// Is 业务作用：让宿主识别固定积压读取分类，不解析驱动正文。
// 参数说明：
// - target：目标错误分类。
// 返回：ErrBacklogUnavailable为true，其它原因沿原错误链匹配。
func (e *backlogFailure) Is(target error) bool {
	return target == ErrBacklogUnavailable
}

// GoString 业务作用：详细格式化也不展开原事件或驱动材料。
// 参数说明: 无。
// 返回：固定安全摘要。
func (e backlogFailure) GoString() string {
	return ErrBacklogUnavailable.Error()
}

// observeBacklog 业务作用：以固定有界读取来源记录失败、容量、取消及恢复，不按事件类型扩张门禁。
// 参数说明：
// - cause：读取结果，不输出原正文。
// - category：固定0执行失败、1准入或容量、2执行前取消。
// 返回：失败ERROR、受控拒绝WARN、执行前取消INFO，健康恢复INFO；实际观察结束前保留读取额度。
func (s *appendState) observeBacklog(cause error, category int) {
	if cause == nil {
		for i := range s.backlogFaults {
			if event := s.backlogFaults[i].Recovery(); event.Emit {
				outboxLogger.Info("PostgreSQL outbox backlog observation recovered", "operation", "backlog_recovered", "category", i, "suppressed", event.Suppressed)
			}
		}
		outboxLogger.Debug("PostgreSQL outbox backlog observed", "operation", "backlog")
		return
	}
	if event := s.backlogFaults[category].Failure(); event.Emit {
		switch category {
		case 1:
			outboxLogger.Warn("PostgreSQL outbox backlog admission declined", "operation", "backlog_reject", "category", category, "suppressed", event.Suppressed)
		case 2:
			outboxLogger.Info("PostgreSQL outbox backlog canceled before execution", "operation", "backlog_reject", "category", category, "suppressed", event.Suppressed)
		default:
			outboxLogger.Error("PostgreSQL outbox backlog observation failed", "operation", "backlog_reject", "category", category, "suppressed", event.Suppressed)
		}
	}
}
