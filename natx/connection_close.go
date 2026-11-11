package natx

import (
	"database/sql"
	"reflect"
)

// captureConnectionRetirement 业务作用：冻结原pgx物理连接的关闭观察器，区分健康返池和返池时触发的SDK退役。
// 参数说明：
// - conn：已按实际pgx驱动复验并冻结CleanupDone的原借用。
// 返回：原生IsClosed观察器；类型、签名或Raw失败时拒绝，不到其它池寻找替代证据。
func captureConnectionRetirement(conn *sql.Conn) (func() bool, error) {
	var observe func() bool
	err := conn.Raw(func(raw any) error {
		value, err := cleanupGetter(reflect.ValueOf(raw), "github.com/jackc/pgx/v5/stdlib", "Conn", "Conn")
		if err != nil {
			return err
		}
		value, err = cleanupGetter(value, "github.com/jackc/pgx/v5", "Conn", "PgConn")
		if err != nil {
			return err
		}
		closed, err := cleanupGetter(value, "github.com/jackc/pgx/v5/pgconn", "PgConn", "IsClosed")
		if err != nil || closed.Kind() != reflect.Bool {
			return ErrDriverCleanup
		}
		method := value.MethodByName("IsClosed")
		observe = func() bool {
			return method.Call(nil)[0].Bool()
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if observe == nil {
		return nil, ErrDriverCleanup
	}
	return observe, nil
}

// closePooledConnection 业务作用：等待普通返池的真实调用及defer；若本次返池直接触发pgx退役，继续等待原SDK退出。
// 参数说明：
// - conn：原普通借用，不取得替代连接。
// - cleanup：最初物理借用冻结的原CleanupDone，同步驱动为nil。
// - retired：实际pgx原连接的固定观察器，其它驱动为nil。
// 返回：首次Close错误或固定异常分类及是否已等待原SDK；健康连接返池后新发生的池策略退役仍由宿主持池者负责。
func closePooledConnection(conn *sql.Conn, cleanup <-chan struct{}, retired func() bool) (error, bool) {
	var result error
	done := make(chan struct{})
	go func() {
		normal := false
		defer close(done)
		defer func() {
			if recover() != nil {
				result = ErrConnectionClosePanic
			} else if !normal {
				result = ErrConnectionCloseExit
			}
		}()
		result = conn.Close()
		normal = true
	}()
	<-done
	if retired != nil && retired() {
		// 本次返池已触发逻辑关闭时，容量必须留到其网络清理真实退出，不能把IsClosed当完成信号。
		waitDriverCleanup(cleanup)
		return result, true
	}
	return result, false
}
