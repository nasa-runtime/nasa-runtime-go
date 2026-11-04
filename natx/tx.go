// Package natx 提供通过 context.Context 传播的数据库事务。
// 嵌套 Run 共享外层事务，内层失败会标记 rollback-only；事务外连接由使用方安装和管理。
// 当前使用单个 sql.DB，不提供跨数据源原子提交，也不将提交错误解释为确定回滚。
package natx

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync/atomic"
)

// ErrRollbackOnly：嵌套层失败（即便被外层吞掉错误）导致最外层整体回滚时返回的具名错误
// （对照 Rust tx 的 RollbackOnly 变体）。调用方可用 errors.Is 识别"事务被强制回滚"。
var ErrRollbackOnly = errors.New("tx: 事务被标记为 rollback-only，已整体回滚")

// ErrNoTx：MandatoryConn 在【不处于事务中】时返回，防关键写静默 autocommit（对照 Rust mandatory_conn）。
var ErrNoTx = errors.New("tx: 当前不在事务中（MandatoryConn 要求必须在事务内）")

// txState 是一次最外层事务的共享状态：tx 句柄 + rollback-only 标志 + 首个触发回滚的错因。
// 存指针进 ctx，使嵌套 Run 能把"整体必须回滚"的信号回传给最外层（context value 本身不可变，
// 故用指向可变状态的指针；rollbackOnly 用 atomic 兼顾并发 fn 内并发子调用的安全）。
type txState struct {
	tx           *sql.Tx
	rollbackOnly atomic.Bool
	cause        error // 首个触发 rollback-only 的业务错（仅由 CAS 成功翻转标志的那一方写入）
}

// DBTX 是"当前连接"的统一抽象：*sql.DB(连接池)与 *sql.Tx(事务)都实现了这组方法，
// 因此 repo 可以对 Conn(ctx) 的返回值统一编程，无需关心当前到底在不在事务里。
//
// 方法集与 database/sql 标准签名严格对齐（*sql.DB、*sql.Tx 均原生实现）：
type DBTX interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	PrepareContext(ctx context.Context, query string) (*sql.Stmt, error)
}

// 编译期断言：*sql.DB 与 *sql.Tx 必须都满足 DBTX（接口签名写错会在此处报错）。
var (
	_ DBTX = (*sql.DB)(nil)
	_ DBTX = (*sql.Tx)(nil)
)

// txKeyType 是 context value 的私有 key 类型。用未导出的具名空结构体而非字符串，
// 杜绝跨包 key 碰撞（context.WithValue 的惯用法）。
type txKeyType struct{}

// txKey 是事务在 ctx 中的存放键。包内唯一实例。
var txKey = txKeyType{}

// pool 是全局连接池（= Rust 的 OnceLock<MySqlPool> POOL）。
// 不在事务里时 Conn 从这里取连接；Run 在最外层从这里 BeginTx。
// 由 Init 注入一次。用包级变量而非传参，是为了让 repo 的 Conn(ctx) 在 ctx 里没有
// 事务时仍能拿到池——与 Rust tx::conn() 取 POOL 的落点一致。
var pool *sql.DB

// Init 注入全局连接池（= Rust tx::init）。main 启动建好 *sql.DB 后调用一次。
//
// 注：Go 的 *sql.DB 本身就是连接池（内部维护连接，并发安全），无需像 Rust 那样区分
// Pool 与 Connection——直接持有这一个句柄即可。
func Init(db *sql.DB) {
	pool = db
}

// Run 在事务中执行 fn（= Rust tx::run + #[transactional] 宏）。
//
// 传播语义 REQUIRED：
//   - 若 ctx 已携带事务（外层 Run 已 begin）→ 直接复用、不另开事务，fn 在外层事务里跑，
//     提交/回滚一律交给【最外层】Run 统一处理（嵌套 Run 只是透明地加入外层）。
//   - 否则为最外层：从池 BeginTx 开启事务，注入 ctx 后跑 fn；
//     fn 返回 nil → COMMIT；fn 返回 err → ROLLBACK。
//
// 回滚不掩盖业务错：fn 返回 err 时即便 Rollback 本身再出错，也只 log/忽略其错误，
// 始终返回原始业务错 err——业务方真正关心的是导致回滚的原因，而非回滚动作的副作用。
func Run(ctx context.Context, fn func(ctx context.Context) error) error {
	// ── 传播判定：ctx 里已有事务，说明处在外层 Run 的事务作用域内 ──
	// 这正是 Go 用 context 显式传递替代 Rust task_local 隐式传播的关键点：
	// Rust 靠 CUR_TX.try_with 探测调用栈上的 task_local；Go 靠 ctx.Value 探测显式传入的 ctx。
	if st := fromCtx(ctx); st != nil {
		// 嵌套：直接复用外层事务跑 fn。不 begin、不 commit、不 rollback——这些全交最外层。
		err := fn(ctx)
		if err != nil {
			// ★rollback-only（对齐 Rust：嵌套层失败即把整笔事务标记为只能回滚）——
			// 即便外层把这个 err 吞掉（if err!=nil{log;return nil}），最外层提交前也会看到标志并整体回滚，
			// 杜绝"内层写已失败、外层吞错、最外层却 Commit"的脏提交。CAS 成功的一方记录首因。
			if st.rollbackOnly.CompareAndSwap(false, true) {
				st.cause = err
			}
		}
		return err
	}

	// ── 最外层：从连接池开启一个真正的事务 ──
	tx, err := pool.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	st := &txState{tx: tx}

	// 把共享状态塞进 ctx 传给 fn。fn 体内及其嵌套调用凡用此 ctx 调 Conn 的都拿到同一 *sql.Tx。
	txCtx := context.WithValue(ctx, txKey, st)

	// ★panic 兜底（对齐 Rust Transaction 的 RAII Drop 回滚）：fn panic 时确定性回滚再重新抛出，
	// 否则 *sql.Tx 绑定的连接停在"事务进行中"→ 连接泄漏 + 事务悬挂（可能持锁）。
	// 仅处理 panic；正常 return（含业务错/rollback-only/commit）由下方显式分支处理，两者不重叠。
	defer func() {
		if r := recover(); r != nil {
			_ = tx.Rollback()
			panic(r)
		}
	}()

	if err := fn(txCtx); err != nil {
		// ── 业务失败 → 回滚 ── 回滚错误不掩盖原始业务错（Rollback 返回值刻意丢弃）。
		_ = tx.Rollback()
		return err
	}

	// ── fn 返回 nil，但若嵌套层曾失败把事务标成 rollback-only，则整体回滚而非提交 ──
	if st.rollbackOnly.Load() {
		_ = tx.Rollback()
		if st.cause != nil {
			return fmt.Errorf("%w: 首因 %v", ErrRollbackOnly, st.cause)
		}
		return ErrRollbackOnly
	}

	// ── 业务成功且无 rollback-only → 提交 ──
	return tx.Commit()
}

// Conn 返回"当前连接"（= Rust tx::conn）：
//   - ctx 中携带事务 → 返回该 *sql.Tx，写入随最外层 Run 一起提交/回滚；
//   - 否则 → 返回全局连接池 *sql.DB，从池取连接执行（不在任何事务内）。
//
// repo 的每条 query 都应走 Conn(ctx)，例如：
//
//	natx.Conn(ctx).ExecContext(ctx, "INSERT ...", a, b)
//
// 这就是"ctx 里取得到事务就用事务、取不到就用池"的落点——是 repo 能否加入 ambient
// 事务的唯一开关：走 Conn(ctx) 才参与事务；若 repo 自己抓了别的 *sql.DB 则绕过事务、
// 写入不会随回滚撤销（对照 Rust conn() 文档里的"self.pool 静默脏写陷阱"）。
//
// 返回 DBTX 接口而非具体类型，让 repo 对两种来源统一编程。
func Conn(ctx context.Context) DBTX {
	if st := fromCtx(ctx); st != nil {
		return st.tx
	}
	return pool
}

// MandatoryConn 返回当前事务连接；【不在事务中则返回 ErrNoTx】（对照 Rust mandatory_conn）。
// 用于关键写路径：避免 repo 在忘记 Run 包裹时悄悄走连接池 autocommit 单条提交、绕过事务原子性。
func MandatoryConn(ctx context.Context) (DBTX, error) {
	if st := fromCtx(ctx); st != nil {
		return st.tx, nil
	}
	return nil, ErrNoTx
}

// fromCtx 从 ctx 取出当前事务共享状态；没有则返回 nil。
// 单独抽出来，让 Run 的传播判定与 Conn 的取连接复用同一处探测逻辑。
func fromCtx(ctx context.Context) *txState {
	// 类型断言的双返回值形式：ctx 里没有 txKey 或类型不符时 ok=false，返回 nil。
	st, _ := ctx.Value(txKey).(*txState)
	return st
}
