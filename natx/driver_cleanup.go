package natx

import (
	"database/sql"
	"errors"
	"reflect"

	"nasa/nalog"
)

var (
	ErrDriverCleanup   = errors.New("natx: native driver cleanup unconfirmed")
	driverCleanupFault nalog.EventGate
)

type driverCleanupFailure struct {
	cause error
}

// Error 业务作用：保持原生清理失败的默认摘要安全，不展开驱动、连接或异常正文。
// 参数说明: 无。
// 返回：固定未确认清理分类。
func (e driverCleanupFailure) Error() string {
	return ErrDriverCleanup.Error()
}

// GoString 业务作用：防止详细格式化展开首次物理关闭证据。
// 参数说明: 无。
// 返回：固定安全摘要。
func (e driverCleanupFailure) GoString() string {
	return e.Error()
}

// Unwrap 业务作用：给授权宿主保留清理分类和原关闭原因，不将其写入普通日志。
// 参数说明: 无。
// 返回：固定分类及非空原原因的新切片。
func (e driverCleanupFailure) Unwrap() []error {
	if e.cause == nil {
		return []error{ErrDriverCleanup}
	}
	return []error{ErrDriverCleanup, e.cause}
}

// pgxDriver 业务作用：限制额外清理协议只应用于已知原生pgx stdlib驱动，不向任意驱动调用同名方法。
// 参数说明：
// - description：冻结的实际驱动类型描述。
// 返回：原生pgx stdlib为true，其它驱动沿各自同步Close合同。
func pgxDriver(description string) bool {
	return description == "github.com/jackc/pgx/v5/stdlib.Driver"
}

// captureDriverCleanup 业务作用：在任何SQL可能使原连接失效前，冻结pgx底层全部清理退出的观察通道。
// 参数说明：
// - conn：本次实际借出的原物理连接。
// - description：实际驱动描述，只有原生pgx启用该协议。
// 返回：其它驱动为nil通道；pgx必须取得非nil原CleanupDone，形状不符或Raw失败时拒绝业务执行。
func captureDriverCleanup(conn *sql.Conn, description string) (<-chan struct{}, error) {
	if !pgxDriver(description) {
		return nil, nil
	}
	var done <-chan struct{}
	err := conn.Raw(func(raw any) error {
		value, err := cleanupGetter(reflect.ValueOf(raw), "github.com/jackc/pgx/v5/stdlib", "Conn", "Conn")
		if err != nil {
			return err
		}
		value, err = cleanupGetter(value, "github.com/jackc/pgx/v5", "Conn", "PgConn")
		if err != nil {
			return err
		}
		value, err = cleanupGetter(value, "github.com/jackc/pgx/v5/pgconn", "PgConn", "CleanupDone")
		if err != nil {
			return err
		}
		channel, ok := value.Interface().(chan struct{})
		if !ok || channel == nil {
			return ErrDriverCleanup
		}
		done = channel
		return nil
	})
	if err != nil || done == nil {
		return nil, &driverCleanupFailure{cause: err}
	}
	return done, nil
}

// cleanupGetter 业务作用：只调用已核对包路径、命名指针和无参单返回签名的原生清理访问器。
// 参数说明：
// - value：原生链路当前值，不能来自任意业务材料。
// - packagePath：内部固定的预期包路径。
// - typeName：内部固定的命名类型。
// - methodName：内部固定的无副作用访问器名称。
// 返回：原访问器交付的值；nil、错误类型或签名在调用前拒绝，不调用对象格式化或结构字段。
func cleanupGetter(value reflect.Value, packagePath, typeName, methodName string) (reflect.Value, error) {
	if !value.IsValid() || value.Kind() != reflect.Pointer || value.IsNil() {
		return reflect.Value{}, ErrDriverCleanup
	}
	typeOf := value.Type().Elem()
	if typeOf.PkgPath() != packagePath || typeOf.Name() != typeName {
		return reflect.Value{}, ErrDriverCleanup
	}
	method := value.MethodByName(methodName)
	if !method.IsValid() || method.Type().NumIn() != 0 || method.Type().NumOut() != 1 {
		return reflect.Value{}, ErrDriverCleanup
	}
	return method.Call(nil)[0], nil
}

// waitDriverCleanup 业务作用：等待原SDK清理和其派生网络收尾真实退出，不创建新期限或替代清理者。
// 参数说明：
// - done：最初物理借用时捕获的原生清理通道，可为nil表示同步驱动。
// 返回：原CleanupDone实际关闭后才返回，不执行日志，不推断数据库提交或租约释放。
func waitDriverCleanup(done <-chan struct{}) {
	if done == nil {
		return
	}
	// 驱动的逻辑closed状态不能代替底层网络收尾，观察取消不得提前释放原物理责任。
	<-done
}

// observeDriverCleanupComplete 业务作用：在首次清理证据已保存、底层SDK实际退出后观察完成，不提前释放来源责任。
// 参数说明: 无。
// 返回：输出INFO，不将SDK退出解释为事务结果或服务端租约解除，不持控制锁。
func observeDriverCleanupComplete() {
	transactionLogger.Info("native SQL driver cleanup exited", "operation", "driver_cleanup_complete")
}

// observeDriverCleanupWait 业务作用：观察原来源排干期限及后续真实完成，不取消SDK原清理者。
// 参数说明：
// - expired：当前观察是否因原context结束而未取得排干事实。
// 返回：等待结束有限WARN、后续排干INFO恢复；不在来源控制锁内输出。
func (s *sourceState) observeDriverCleanupWait(expired bool) {
	if expired {
		if event := s.cleanupWaits.Failure(); event.Emit {
			transactionLogger.Warn("native SQL source drain wait expired", "operation", "driver_cleanup_wait", "source_generation", s.identity.Generation, "suppressed", event.Suppressed)
		}
	} else if event := s.cleanupWaits.Recovery(); event.Emit {
		transactionLogger.Info("native SQL source drain observed", "operation", "driver_cleanup_wait_complete", "source_generation", s.identity.Generation, "suppressed", event.Suppressed)
	}
}

// poisonDriverCleanup 业务作用：缺少清理证据时永久撤销原来源准入，避免之后成功掩盖首次未确认退役。
// 参数说明：
// - cause：原捕获、驱动关闭或异常退出证据。
// 返回：固定原来源保存首次安全包装；不关闭宿主池或等待其它调用。
func (s *sourceState) poisonDriverCleanup(cause error) {
	s.mu.Lock()
	if s.cleanupErr == nil {
		s.cleanupErr = &driverCleanupFailure{cause: cause}
	}
	s.closed = true
	s.mu.Unlock()
}

// observeDriverCleanup 业务作用：在保护状态生效后记录清理证据缺失及后续有效捕获的固定恢复，不保留原对象。
// 参数说明：
// - valid：本次原生清理证据是否可用。
// 返回：缺失有限ERROR，恢复INFO；不输出原类型值、连接或错误正文。
func observeDriverCleanup(valid bool) {
	if valid {
		if event := driverCleanupFault.Recovery(); event.Emit {
			transactionLogger.Info("native SQL cleanup evidence recovered", "operation", "driver_cleanup_recovered", "suppressed", event.Suppressed)
		}
	} else if event := driverCleanupFault.Failure(); event.Emit {
		transactionLogger.Error("native SQL cleanup unconfirmed", "operation", "driver_cleanup_reject", "suppressed", event.Suppressed)
	}
}
