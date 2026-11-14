//go:build linux || darwin

package natxsqlite

import (
	"strings"
	"sync"
	"time"

	"modernc.org/libc"
	sqlite "modernc.org/sqlite/lib"
)

var nativeStatements sync.Map

type nativeStatement struct {
	budget       statementBudget
	write        bool
	schemaChange bool
	finished     bool
	busyStarted  time.Time
	busyTimeout  time.Duration
	control      transactionControl
	inspection   uint8
	historyWrite uint8
}

// nativeStatementFor 业务作用：让静态原生回调只读取当前真实执行窗口，不把可移动Go指针传入原生ABI。
// 参数说明：
// - connection：当前原生句柄的整数身份，登记只在原生独占窗口中生效。
// 返回：被真实操作及map共同保活的状态；缺席或已结束时nil，回调据此封闭权限。
func nativeStatementFor(connection uintptr) *nativeStatement {
	value, exists := nativeStatements.Load(connection)
	if !exists {
		return nil
	}
	state, ok := value.(*nativeStatement)
	if !ok || state.finished {
		return nil
	}
	return state
}

// statementProgress 业务作用：在SQLite VM的合作式边界检查原预算与停止，不调用宿主context函数或记录日志。
// 参数说明：
// - tls：当前引擎线程上下文，不取得额外权限。
// - connection：被真实操作保活的原生连接整数身份。
// 返回：状态缺席或预算失效时非零请求终止，仍由真实step/finalize负责退出。
func statementProgress(tls *libc.TLS, connection uintptr) int32 {
	state := nativeStatementFor(connection)
	if state == nil || state.budget.interrupted() != nil {
		return 1
	}
	return 0
}

// statementBusy 业务作用：让原生锁等待同时遵守固定busy上限和操作总预算，取消不留下无限后台等待。
// 参数说明：
// - tls：引擎线程上下文，不用于外部IO。
// - connection：当前真实连接身份。
// - attempt：本轮原生锁等待次数，零开始重新计时。
// 返回：每次最多退避1毫秒，原预算及busy期限仍有效才继续；不重放业务SQL。
func statementBusy(tls *libc.TLS, connection uintptr, attempt int32) int32 {
	state := nativeStatementFor(connection)
	if state == nil || state.budget.interrupted() != nil {
		return 0
	}
	if attempt == 0 {
		state.busyStarted = time.Now()
	}
	remaining := state.busyTimeout - time.Since(state.busyStarted)
	if remaining <= 0 {
		return 0
	}
	time.Sleep(min(time.Millisecond, remaining, max(0, time.Until(state.budget.deadline))))
	if state.budget.interrupted() != nil || time.Since(state.busyStarted) >= state.busyTimeout {
		return 0
	}
	return 1
}

// statementAuthorization 业务作用：在真正prepare及引擎重新编译时约束业务权限，事务、附加库与迁移历史始终由框架独占。
// 参数说明：
// - tls：引擎线程上下文，不执行宿主回调。
// - connection：原生连接整数身份，缺席即拒绝。
// - action：SQLite实际授权动作。
// - first：引擎给出的对象或PRAGMA名称。
// - second：引擎给出的对象或函数名称。
// - database：引擎schema名称，本入口不授予附加库权限。
// - trigger：引擎触发器名称，触发器执行同样遵守当前权限。
// 返回：允许或整体拒绝，不使用IGNORE静默改变数据；不记录SQL或引擎材料。
func statementAuthorization(tls *libc.TLS, connection uintptr, action int32, first, second, database, trigger uintptr) int32 {
	state := nativeStatementFor(connection)
	if state == nil || state.budget.interrupted() != nil {
		return sqlite.SQLITE_DENY
	}
	left, right := libc.GoString(first), libc.GoString(second)
	if state.historyWrite != 0 {
		// 该许可只由精确固定的创建/INSERT文本取得；原事务和布局先核验，触发器及任意函数仍不得借此执行。
		if trigger != 0 && libc.GoString(trigger) != "" {
			return sqlite.SQLITE_DENY
		}
		if action == sqlite.SQLITE_FUNCTION {
			if strings.EqualFold(right, "current_timestamp") {
				return sqlite.SQLITE_OK
			}
			return sqlite.SQLITE_DENY
		}
		if database != 0 && libc.GoString(database) != "main" {
			return sqlite.SQLITE_DENY
		}
		if action == sqlite.SQLITE_INSERT && (left == "sqlite_master" || strings.EqualFold(left, "_sqlx_migrations")) || state.historyWrite == 1 && (action == sqlite.SQLITE_CREATE_TABLE || action == sqlite.SQLITE_CREATE_INDEX || action == sqlite.SQLITE_UPDATE && left == "sqlite_master") || action == sqlite.SQLITE_READ || action == sqlite.SQLITE_SELECT {
			return sqlite.SQLITE_OK
		}
		return sqlite.SQLITE_DENY
	}
	if state.inspection != 0 {
		// 检查只编译框架固定只读PRAGMA，拒绝设置值及任何写入动作，权限不扩散到业务或下一命令。
		if state.inspection == 1 && action == sqlite.SQLITE_FUNCTION && strings.EqualFold(right, "current_timestamp") {
			// quick_check会重新核对SQLx历史的CURRENT_TIMESTAMP默认值；只开放该无副作用时钟函数，不授予其它函数或写权限。
			return sqlite.SQLITE_OK
		}
		pragma := "quick_check"
		argument := ""
		if state.inspection == 2 {
			pragma = "foreign_key_check"
		} else if state.inspection == 3 {
			pragma = "user_version"
		} else if state.inspection == 4 {
			// 只有内部固定main历史布局语句取得table_xinfo权限，不能把它扩散为业务PRAGMA或任意表检查。
			pragma = "table_xinfo"
			argument = "_sqlx_migrations"
		}
		if action == sqlite.SQLITE_READ || action == sqlite.SQLITE_SELECT || action == sqlite.SQLITE_PRAGMA && left == pragma && right == argument {
			return sqlite.SQLITE_OK
		}
		return sqlite.SQLITE_DENY
	}
	if state.control != 0 {
		// 事务控制只由固定内部命令取得单一授权，不能把业务SQL的其它权限带入该窗口。
		verb := "BEGIN"
		if state.control == controlCommit {
			verb = "COMMIT"
		} else if state.control == controlRollback {
			verb = "ROLLBACK"
		}
		if action == sqlite.SQLITE_TRANSACTION && left == verb {
			return sqlite.SQLITE_OK
		}
		return sqlite.SQLITE_DENY
	}
	switch action {
	case sqlite.SQLITE_TRANSACTION, sqlite.SQLITE_SAVEPOINT, sqlite.SQLITE_ATTACH, sqlite.SQLITE_DETACH,
		sqlite.SQLITE_CREATE_TEMP_TABLE, sqlite.SQLITE_CREATE_TEMP_INDEX, sqlite.SQLITE_CREATE_TEMP_VIEW, sqlite.SQLITE_CREATE_TEMP_TRIGGER,
		sqlite.SQLITE_DROP_TEMP_TABLE, sqlite.SQLITE_DROP_TEMP_INDEX, sqlite.SQLITE_DROP_TEMP_VIEW, sqlite.SQLITE_DROP_TEMP_TRIGGER,
		sqlite.SQLITE_CREATE_VTABLE, sqlite.SQLITE_DROP_VTABLE:
		return sqlite.SQLITE_DENY
	}
	if (strings.EqualFold(left, "_sqlx_migrations") || strings.EqualFold(right, "_sqlx_migrations")) && action != sqlite.SQLITE_READ && action != sqlite.SQLITE_SELECT {
		return sqlite.SQLITE_DENY
	}
	if action == sqlite.SQLITE_FUNCTION {
		for _, forbidden := range []string{
			"load_extension",
			"writefile",
			"readfile",
			"eval",
			"__nasa_connection_owner",
			"__nasa_physical_owner",
		} {
			if strings.EqualFold(right, forbidden) {
				return sqlite.SQLITE_DENY
			}
		}
	}
	if action == sqlite.SQLITE_ALTER_TABLE && state.write {
		// ADD COLUMN CHECK需要SQLite自身检查已有行，该权利只属于当前单条ALTER的原生执行窗口。
		state.schemaChange = true
	}
	if action == sqlite.SQLITE_PRAGMA && !(state.schemaChange && strings.EqualFold(left, "quick_check")) {
		return sqlite.SQLITE_DENY
	}
	if !state.write {
		switch action {
		case sqlite.SQLITE_INSERT, sqlite.SQLITE_UPDATE, sqlite.SQLITE_DELETE,
			sqlite.SQLITE_CREATE_TABLE, sqlite.SQLITE_DROP_TABLE, sqlite.SQLITE_ALTER_TABLE,
			sqlite.SQLITE_CREATE_INDEX, sqlite.SQLITE_DROP_INDEX,
			sqlite.SQLITE_CREATE_TRIGGER, sqlite.SQLITE_DROP_TRIGGER,
			sqlite.SQLITE_CREATE_VIEW, sqlite.SQLITE_DROP_VIEW:
			return sqlite.SQLITE_DENY
		}
	}
	return sqlite.SQLITE_OK
}
