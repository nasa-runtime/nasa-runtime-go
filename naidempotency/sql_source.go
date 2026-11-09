package naidempotency

import (
	"context"
	"reflect"
	"strings"
	"sync/atomic"
	"unicode/utf8"

	"nasa/nalog"
	"nasa/natx"
)

// TransactionSource必须由固定代际的natx来源实现，不能按名称动态切换连接池。
type TransactionSource interface {
	// Run 业务作用：使用同源REQUIRED事务，内层失败撤销外层提交资格。
	// 参数说明：
	// - ctx：同源事务或原操作预算。
	// - action：同步完成全部子操作的闭包。
	// 返回：原事务裁决，外层nil只表示提交得到确认。
	Run(ctx context.Context, action func(context.Context) error) error
	// Conn 业务作用：取得当前固定来源的事务连接，不得回退为独立autocommit。
	// 参数说明：
	// - ctx：原Run交付的事务context。
	// 返回：活跃同源DBTX，来源或寿命不符时拒绝。
	Conn(ctx context.Context) (natx.DBTX, error)
	// Identity 业务作用：描述已冻结的来源代际，供启动绑定复验。
	// 参数说明: 无。
	// 返回：不可变来源身份；名称本身不是连接权限。
	Identity() natx.SourceIdentity
}

type sqlStoreState struct {
	backend   error
	label     string
	source    TransactionSource
	identity  natx.SourceIdentity
	limit     int
	bodyLimit int
	headers   map[string]struct{}
	active    atomic.Int64
	faults    [5]nalog.EventGate
}

// nilTransactionSource 业务作用：在调用来源方法前拒绝接口中的类型化nil，不取得虚假的来源身份。
// 参数说明：
// - source：宿主借入的事务来源。
// 返回：空接口或可空动态值为nil时true。
func nilTransactionSource(source TransactionSource) bool {
	if source == nil {
		return true
	}
	value := reflect.ValueOf(source)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return value.IsNil()
	default:
		return false
	}
}

// validPersistentKey 业务作用：在持久写入前确认四段身份满足现有跨语言字节边界，禁止截断或字符替换。
// 参数说明：
// - key：原始租户、主体、路由与客户端key。
// 返回：非空、合法UTF-8、无NUL且分别不超过128/190/190/190字节时nil；不trim或规范化。
func validPersistentKey(key IdempotencyKey) error {
	for _, item := range []struct {
		value string
		max   int
	}{
		{
			value: key.Tenant,
			max:   128,
		},
		{
			value: key.Subject,
			max:   190,
		},
		{
			value: key.RouteID,
			max:   190,
		},
		{
			value: key.ClientKey,
			max:   190,
		},
	} {
		if item.value == "" || len(item.value) > item.max || strings.ContainsRune(item.value, 0) || !utf8.ValidString(item.value) {
			return ErrInvalid
		}
	}
	return nil
}

// reject 业务作用：拒绝发送前也撤销已有事务的提交资格，避免宿主忽略存储失败后提交业务事实。
// 参数说明：
// - ctx：可能带已有事务的原context。
// - cause：固定参数、容量或来源拒绝原因。
// 返回：无事务时原错误；存在事务时仅标记其rollback-only，不取得池或执行SQL。
func (s *sqlStoreState) reject(ctx context.Context, cause error) error {
	if ctx != nil {
		if _, err := natx.MandatoryConn(ctx); err == nil {
			// 来源退役也不能让已有业务事务忽略错误后提交；只撤销提交权，不借用其它来源。
			return natx.Run(ctx, func(context.Context) error {
				return cause
			})
		}
	}
	return cause
}

// run 业务作用：以有限实际操作额度在同源事务内执行，外层调用只在提交确认后交付业务裁决。
// 参数说明：
// - ctx：原操作或环境事务context。
// - action：包含全部SQL、行关闭及有界响应解码的同步动作。
// - completed：提交或同源内层成功后观察固定业务裁决的内部动作，可为nil。
// 返回：错误保留原提交或回滚证据但默认脱敏；观察和实际事务退出后才归还额度。
func (s *sqlStoreState) run(ctx context.Context, action func(context.Context, natx.DBTX) error, completed func()) (err error) {
	err = s.backend
	accepted := false
	defer func() {
		if accepted {
			// 实际观察退出前保留额度，日志异常也经defer归还，不创建替代执行者。
			defer s.active.Add(-1)
		}
		s.observe(ctx, err)
		if err == nil && completed != nil {
			completed()
		}
	}()
	if ctx == nil {
		return ErrInvalid
	}
	if s.source.Identity() != s.identity {
		return s.reject(ctx, ErrInvalid)
	}
	for {
		active := s.active.Load()
		if active >= int64(s.limit) {
			return s.reject(ctx, ErrCapacity)
		}
		if s.active.CompareAndSwap(active, active+1) {
			accepted = true
			break
		}
	}
	err = s.source.Run(ctx, func(txCtx context.Context) error {
		conn, err := s.source.Conn(txCtx)
		if err != nil {
			return err
		}
		return action(txCtx, conn)
	})
	if err != nil {
		return &storeFailure{
			kind:  s.backend,
			cause: s.reject(ctx, err),
		}
	}
	return nil
}
