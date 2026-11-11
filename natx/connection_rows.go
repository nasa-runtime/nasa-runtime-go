package natx

import (
	"database/sql"
	"errors"
	"reflect"
	"sync"
)

var ErrConnectionRowsClosed = errors.New("natx: pooled result scope is closed")
var ErrConnectionRowsBusy = errors.New("natx: pooled result operation already active")
var ErrConnectionScanTarget = errors.New("natx: unsupported pooled result target")

// Rows只在原同步查询消费内开放列、取行和扫描，不交付Close或原始结果流。
type Rows struct{ state *connectionRowsState }
type connectionRowsState struct {
	mu      sync.Mutex
	rows    *sql.Rows
	columns []string
	active  bool
	busy    bool
	failure error
	running sync.WaitGroup
}

// begin 业务作用：拒绝结束后和并发的结果访问，已受理扫描继续持有真实资源责任。
// 参数说明: 无。
// 返回：原结果状态及执行位；拒绝不触驱动，并发拒绝保留为消费失败。
func (r *Rows) begin() (*connectionRowsState, error) {
	if r == nil || r.state == nil {
		return nil, ErrConnectionRowsClosed
	}
	state := r.state
	state.mu.Lock()
	defer state.mu.Unlock()
	if !state.active {
		return nil, ErrConnectionRowsClosed
	}
	if state.failure != nil {
		return nil, state.failure
	}
	if state.busy {
		state.failure = ErrConnectionRowsBusy
		return nil, ErrConnectionRowsBusy
	}
	state.busy = true
	state.running.Add(1)
	return state, nil
}

// end 业务作用：在驱动及宿主Scanner真实返回后归还结果操作位，失败不因消费方忽略而丢失。
// 参数说明：
// - cause：原读取或映射终态，异常退出使用固定中断分类。
// 返回：首错保留，已封闭结果的等待者仅在实际操作退出后才能继续关闭。
func (s *connectionRowsState) end(cause error) {
	s.mu.Lock()
	if cause != nil && s.failure == nil {
		s.failure = cause
	}
	s.busy = false
	s.mu.Unlock()
	s.running.Done()
}

// Columns 业务作用：交付独立列名副本，受原消费寿命和并发门禁约束。
// 参数说明: 无。
// 返回：原结果列名；结束或并发访问拒绝，不暴露驱动或控制权。
func (r *Rows) Columns() ([]string, error) {
	state, err := r.begin()
	if err != nil {
		return nil, err
	}
	defer state.end(nil)
	return append([]string(nil), state.columns...), nil
}

// Next 业务作用：在当前消费内推进原结果，驱动失败保留到整个查询终态。
// 参数说明: 无。
// 返回：存在下一行为true，结束或拒绝为false，原因可由Err读取；不会另开查询或自动重放。
func (r *Rows) Next() (next bool) {
	state, err := r.begin()
	if err != nil {
		return false
	}
	cause := ErrConnectionInterrupted
	defer func() {
		state.end(cause)
	}()
	next = state.rows.Next()
	cause = nil
	if !next {
		cause = state.rows.Err()
	}
	return next
}

// Err 业务作用：读取结果消费失败事实，正常耗尽和未命中不伪装为驱动错误。
// 参数说明: 无。
// 返回：已保留的首错、驱动终态或nil；结束后拒绝，不能重新取得取行资格。
func (r *Rows) Err() (err error) {
	state, err := r.begin()
	if err != nil {
		return err
	}
	err = ErrConnectionInterrupted
	defer func() {
		state.end(err)
	}()
	err = state.rows.Err()
	return err
}

// Scan 业务作用：映射当前行并在标准库扫描锁之外调用直接Scanner，异常及defer结束前继续持有原结果。
// 参数说明：
// - destinations：全部列的实际目标，最多32层基本指针；拒绝RawBytes及间接隐藏的Scanner。
// 返回：真实映射结果；失败可能已改变部分目标，消费方须丢弃失败结果，不能靠忽略错误继续发布。
func (r *Rows) Scan(destinations ...any) (err error) {
	state, err := r.begin()
	if err != nil {
		return err
	}
	err = ErrConnectionInterrupted
	defer func() {
		state.end(err)
	}()
	if len(destinations) > MaxConnectionColumns {
		return ErrConnectionColumns
	}
	custom := false
	for _, destination := range destinations {
		if !validConnectionTarget(reflect.TypeOf(destination)) {
			return ErrConnectionScanTarget
		}
		if _, ok := destination.(sql.Scanner); ok {
			custom = true
		}
	}
	if !custom || len(destinations) != len(state.columns) {
		return state.rows.Scan(destinations...)
	}
	redirected := append([]any(nil), destinations...)
	values := make([]any, len(destinations))
	for i, destination := range destinations {
		if _, ok := destination.(sql.Scanner); ok {
			redirected[i] = &values[i]
		}
	}
	// 宿主Scanner在独立列值上执行，不能让panic或Goexit遗留标准库结果关闭锁。
	if err := state.rows.Scan(redirected...); err != nil {
		return err
	}
	for i, destination := range destinations {
		if scanner, ok := destination.(sql.Scanner); ok {
			if err := scanner.Scan(values[i]); err != nil {
				return err
			}
		}
	}
	return nil
}

// validConnectionTarget 业务作用：在标准库递归转换前封闭借用字节和隐藏回调路径，保持扫描关闭可以收敛。
// 参数说明：
// - target：单列目标的静态类型，不调用宿主方法。
// 返回：基本目标或直接Scanner为true，超过32层、RawBytes及间接Scanner为false。
func validConnectionTarget(target reflect.Type) bool {
	for depth := 0; target != nil && target.Kind() == reflect.Pointer; depth++ {
		if depth == 32 || target.Elem() == reflect.TypeFor[sql.RawBytes]() {
			return false
		}
		if target.Implements(reflect.TypeFor[sql.Scanner]()) {
			return depth == 0
		}
		target = target.Elem()
	}
	return true
}

// seal 业务作用：先撤销新结果访问，再等待已进入扫描真实退出，禁止晚到消费触及返池后的连接。
// 参数说明: 无。
// 返回：原消费首错，清除原Rows引用；等待不因context取消提前结束。
func (s *connectionRowsState) seal() error {
	s.mu.Lock()
	s.active = false
	s.mu.Unlock()
	s.running.Wait()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rows = nil
	s.columns = nil
	return s.failure
}

// String 业务作用：普通结果默认格式化不展开列值、原驱动或失败正文。
// 参数说明: 无。
// 返回：固定类型摘要。
func (r Rows) String() string {
	return "natx.Rows"
}

// GoString 业务作用：详细格式化同样保持查询结果私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (r Rows) GoString() string {
	return r.String()
}
