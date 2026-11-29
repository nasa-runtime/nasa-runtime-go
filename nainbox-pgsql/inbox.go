// Package nainbox_pgsql 提供同事务持久Inbox标记与提交确认后的泛型Process及独立持锁保留清理；claim不独立提交。
package nainbox_pgsql

import (
	"context"
	"errors"
	"reflect"
	"sync/atomic"

	core "nasa/nainbox-core"
	"nasa/nalog"
	"nasa/natx"
)

var (
	ErrInvalid           = core.ErrInvalid
	ErrCapacity          = errors.New("nainbox-pgsql: operation capacity exhausted")
	ErrSchema            = errors.New("nainbox-pgsql: incompatible schema")
	ErrDuplicateEvidence = errors.New("nainbox-pgsql: exact duplicate evidence absent")
)

// TransactionSource必须保持原natx的同源嵌套、错误锁存和实际SQL退出语义，不得按名称重新取池。
type TransactionSource interface {
	// Run 业务作用：进入固定来源REQUIRED事务，内层失败撤销外层提交资格。
	// 参数说明：
	// - ctx：同源事务或独立准备原预算。
	// - action：必须同步完成的事务动作。
	// 返回：原裁决；内层nil仅证明动作完成，不证明外层提交。
	Run(ctx context.Context, action func(context.Context) error) error
	// Conn 业务作用：取得原来源当前活跃事务连接，不回退到autocommit。
	// 参数说明：
	// - ctx：原Run传播的事务context。
	// 返回：同源DBTX；事务缺失、会话或来源不符拒绝并保留作用域失败。
	Conn(ctx context.Context) (natx.DBTX, error)
	// Identity 业务作用：复验原来源类型与代际，避免同名换池转移事务责任。
	// 参数说明: 无。
	// 返回：不含连接材料的固定来源描述。
	Identity() natx.SourceIdentity
}

type Config struct {
	Source        TransactionSource
	MaxOperations int
}

// PostgreSQLInbox只借用固定来源，值副本共享真实操作额度，不保留消息集合或取得池关闭权。
type PostgreSQLInbox struct {
	state *inboxState
}
type inboxState struct {
	source        TransactionSource
	identity      natx.SourceIdentity
	limit         int64
	active        atomic.Int64
	faults        [3]nalog.EventGate
	processFaults [3]nalog.EventGate
}

// NewPostgreSQLInbox 业务作用：接流前冻结原生pq或pgx来源与有限并发，并只读核对同事务标记结构。
// 参数说明：
// - ctx：独立准备原预算，不能携带已有SQL作用域。
// - config：固定natx来源或保留原语义的受管绑定，并发1至1024。
// 返回：已核验store；非法配置、来源、结构或取消拒绝，不执行DDL、初始化全局任务或关闭借入池。
func NewPostgreSQLInbox(ctx context.Context, config Config) (*PostgreSQLInbox, error) {
	if err := natx.RequireIndependentContext(ctx); err != nil {
		if err == context.Canceled || err == context.DeadlineExceeded {
			observePreparationCancellation(ctx)
		} else {
			observeConfiguration(ctx, false)
		}
		return nil, core.NewInboxStoreError(err)
	}
	if nilSource(config.Source) || config.MaxOperations < 1 || config.MaxOperations > 1024 {
		observeConfiguration(ctx, false)
		return nil, ErrInvalid
	}
	identity := config.Source.Identity()
	if identity.Generation == 0 || identity.Driver != "github.com/lib/pq.Driver" && identity.Driver != "github.com/jackc/pgx/v5/stdlib.Driver" {
		observeConfiguration(ctx, false)
		return nil, ErrInvalid
	}
	store := &PostgreSQLInbox{state: &inboxState{
		source:   config.Source,
		identity: identity,
		limit:    int64(config.MaxOperations),
	}}
	if err := config.Source.Run(ctx, func(txCtx context.Context) error {
		conn, err := config.Source.Conn(txCtx)
		if err != nil {
			return err
		}
		return validateSchema(txCtx, conn)
	}); err != nil {
		observeConfiguration(ctx, false)
		return nil, core.NewInboxStoreError(err)
	}
	observeConfiguration(ctx, true)
	inboxLogger.InfoContext(ctx, "PostgreSQL inbox prepared", "operation", "prepared", "max_operations", config.MaxOperations)
	if err := ctx.Err(); err != nil {
		observePreparationCancellation(ctx)
		return nil, core.NewInboxStoreError(err)
	}
	return store, nil
}

// nilSource 业务作用：在调用来源方法前拒绝接口中的类型化空来源。
// 参数说明：
// - source：宿主提供的原固定来源。
// 返回：空接口或可空动态值为nil时true，不调用宿主任意方法。
func nilSource(source TransactionSource) bool {
	if source == nil {
		return true
	}
	v := reflect.ValueOf(source)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}

// Claim 业务作用：在原业务事务内写入稳定消息标记，目标主键重复必须以同事务锁定读取补齐精确证据。
// 参数说明：
// - ctx：必须携带原固定来源活跃事务的原context。
// - consumerName：跨副本及重启稳定的消费命名空间，1至128字节。
// - messageID：来源提供且跨重投不变的消息身份，1至190字节。
// 返回：首次为Claimed、目标标记已存在为Duplicate；本方法不提交外层事务，任何失败撤销已有提交资格。
func (i *PostgreSQLInbox) Claim(ctx context.Context, consumerName, messageID string) (claim core.InboxClaim, err error) {
	if i == nil || i.state == nil {
		return 0, core.NewInboxStoreError(reject(ctx, ErrInvalid))
	}
	s := i.state
	accepted, category := false, 0
	err = natx.ErrInterrupted
	defer func() {
		if accepted {
			defer s.active.Add(-1)
		}
		s.observe(ctx, err, category)
	}()
	if ctx == nil || core.ValidateKey(consumerName, messageID) != nil {
		return 0, core.NewInboxStoreError(reject(ctx, ErrInvalid))
	}
	if cause := ctx.Err(); cause != nil {
		category = 2
		return 0, core.NewInboxStoreError(reject(ctx, cause))
	}
	if s.source.Identity() != s.identity {
		return 0, core.NewInboxStoreError(reject(ctx, ErrInvalid))
	}
	// 先证明已有同源事务，不能让随后REQUIRED的Run为缺失上下文创建独立提交。
	if _, cause := s.source.Conn(ctx); cause != nil {
		return 0, core.NewInboxStoreError(reject(ctx, cause))
	}
	if !s.acquire() {
		category = 1
		return 0, core.NewInboxStoreError(reject(ctx, ErrCapacity))
	}
	accepted = true
	var outcome core.InboxClaim
	cause := s.source.Run(ctx, func(txCtx context.Context) error {
		conn, err := s.source.Conn(txCtx)
		if err != nil {
			return err
		}
		outcome, err = claimMessage(txCtx, conn, consumerName, messageID)
		return err
	})
	if cause != nil {
		return 0, core.NewInboxStoreError(reject(ctx, cause))
	}
	return outcome, nil
}

// acquire 业务作用：让事务内事务内claim与整轮process共用固定真实操作额度，值副本不能绕过容量。
// 参数说明: 无。
// 返回：成功原子预留一个操作为true，满额立即false，不建立内部等待队列。
func (s *inboxState) acquire() bool {
	for {
		active := s.active.Load()
		if active >= s.limit {
			return false
		}
		if s.active.CompareAndSwap(active, active+1) {
			return true
		}
	}
}

// reject 业务作用：在无SQL的拒绝路径也锁存原环境事务失败，避免忽略Inbox拒绝后提交局部业务。
// 参数说明：
// - ctx：可能携带已有事务或独占会话的原context。
// - cause：原拒绝原因。
// 返回：原原因或同事务rollback-only证据，不取得池、启动替代事务或改变来源。
func reject(ctx context.Context, cause error) error {
	if ctx != nil {
		if _, err := natx.MandatoryConn(ctx); err == nil {
			// 原事务仍可见时先撤销其提交资格，错误不能因宿主忽略返回值而丢失。
			return natx.Run(ctx, func(context.Context) error {
				return cause
			})
		}
	}
	return cause
}

// SourceIdentity 业务作用：向事务适配器提供 Inbox 冻结的来源代次，用于核对同源业务。
// 参数说明: 无。
// 返回：已准备的实际来源身份；零值没有事务归属。
func (i *PostgreSQLInbox) SourceIdentity() natx.SourceIdentity {
	if i == nil || i.state == nil {
		return natx.SourceIdentity{}
	}
	return i.state.identity
}

// InFlight 业务作用：观察store尚未实际退出的SQL与最终日志责任，不代表外层事务已结束。
// 参数说明: 无。
// 返回：本store及值副本共享的真实操作数，零值为0；外层提交由原Source继续承担。
func (i *PostgreSQLInbox) InFlight() int64 {
	if i == nil || i.state == nil {
		return 0
	}
	return i.state.active.Load()
}

// String 业务作用：阻止默认诊断展开来源实现或连接材料。
// 参数说明: 无。
// 返回：固定store类型摘要。
func (i PostgreSQLInbox) String() string {
	return "nainbox_pgsql.PostgreSQLInbox"
}

// GoString 业务作用：详细格式化同样隐藏原来源与私有状态。
// 参数说明: 无。
// 返回：固定类型摘要。
func (i PostgreSQLInbox) GoString() string {
	return i.String()
}
