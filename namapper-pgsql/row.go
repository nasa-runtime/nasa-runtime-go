package namapper_pgsql

import (
	"database/sql"
	"errors"
	"reflect"
	"sync"
)

var ErrRowClosed = errors.New("namapper-pgsql: row decoding scope ended")
var ErrRowScanRepeated = errors.New("namapper-pgsql: row already scanned")
var ErrRowScanConcurrent = errors.New("namapper-pgsql: row scan already in progress")
var ErrRowNotScanned = errors.New("namapper-pgsql: row decoder did not scan")
var ErrRowScanAborted = errors.New("namapper-pgsql: row scan interrupted")
var ErrBorrowedBytes = errors.New("namapper-pgsql: borrowed row bytes are not supported")
var ErrRowScanTarget = errors.New("namapper-pgsql: unsupported indirect row target")

var scannerType = reflect.TypeFor[sql.Scanner]()
var rawBytesType = reflect.TypeFor[sql.RawBytes]()

type Row interface {
	// Scan 业务作用：在当前行解码作用域内一次映射全部列，不交付Next、Close或原始Rows控制权。
	// 参数说明：
	// - destinations：基本列目标由database/sql映射；直接sql.Scanner在列值复制后执行，不接受间接Scanner或任何指针层的sql.RawBytes。
	// 返回：真实映射错误；并发、重复、已结束或借用字节目标拒绝，失败保留，失败时目标可能已被部分赋值。
	Scan(destinations ...any) error
}

type rowReader struct {
	state *rowState
}

type rowState struct {
	mu       sync.Mutex
	rows     queryRows
	active   bool
	used     bool
	scanning bool
	cause    error
	running  sync.WaitGroup
}

// Scan 业务作用：只允许当前行的一次同步映射，并把已进入的宿主Scanner及其defer计入原行寿命。
// 参数说明：
// - destinations：实际列目标，宿主Scanner在独立列值上执行并自行保证业务对象稳定。
// 返回：真实Scan结果或固定作用域拒绝；任一有效作用域内失败保留，不能靠忽略错误继续发布该行。
func (r *rowReader) Scan(destinations ...any) (err error) {
	state := r.state
	state.mu.Lock()
	if !state.active {
		state.mu.Unlock()
		return ErrRowClosed
	}
	var refusal error
	if state.scanning {
		refusal = ErrRowScanConcurrent
	} else if state.used {
		refusal = ErrRowScanRepeated
	} else if len(destinations) > MaxQueryColumns {
		refusal = ErrColumnCapacity
	} else {
		// 先封闭隐藏回调与借用字节的目标，不能让标准库的递归转换绕过行寿命保护。
		for _, destination := range destinations {
			if cause := validateScanTarget(destination); cause != nil {
				refusal = cause
				break
			}
		}
	}
	if refusal != nil {
		if state.cause == nil {
			state.cause = refusal
		}
		state.mu.Unlock()
		return refusal
	}
	state.used, state.scanning = true, true
	state.running.Add(1)
	rows := state.rows
	state.mu.Unlock()
	returned := false
	defer func() {
		state.mu.Lock()
		if state.cause == nil {
			if !returned {
				state.cause = ErrRowScanAborted
			} else if err != nil {
				state.cause = err
			}
		}
		state.scanning = false
		state.mu.Unlock()
		state.running.Done()
	}()
	customScanner := false
	for _, destination := range destinations {
		if _, ok := destination.(sql.Scanner); ok {
			customScanner = true
			break
		}
	}
	if !customScanner {
		err = rows.Scan(destinations...)
		returned = true
		return err
	}
	columns, cause := rows.Columns()
	if cause != nil {
		err = cause
		returned = true
		return err
	}
	if len(destinations) != len(columns) {
		err = rows.Scan(destinations...)
		returned = true
		return err
	}
	redirected := append([]any(nil), destinations...)
	values := make([]any, len(destinations))
	for i, destination := range destinations {
		if _, custom := destination.(sql.Scanner); custom {
			redirected[i] = &values[i]
		}
	}
	// 标准库扫描只接触基本目标及独立列值，宿主Scanner的panic或Goexit不能遗留其内部关闭锁。
	err = rows.Scan(redirected...)
	if err == nil {
		for i, destination := range destinations {
			if custom, ok := destination.(sql.Scanner); ok {
				err = custom.Scan(values[i])
				if err != nil {
					break
				}
			}
		}
	}
	returned = true
	return err
}

// validateScanTarget 业务作用：在标准库递归映射前封闭间接目标，避免隐藏借用字节或在扫描关闭锁内执行宿主Scanner。
// 参数说明：
// - destination：单列实际目标，只检查静态指针形状，不调用宿主方法或修改对象。
// 返回：最多32层的基本目标或直接Scanner允许；任意指针层的RawBytes、间接Scanner和更深目标拒绝。
func validateScanTarget(destination any) error {
	target := reflect.TypeOf(destination)
	for depth := 0; target != nil && target.Kind() == reflect.Pointer; depth++ {
		if depth == 32 {
			return ErrRowScanTarget
		}
		if target.Elem() == rawBytesType {
			return ErrBorrowedBytes
		}
		if target.Implements(scannerType) {
			if depth == 0 {
				return nil
			}
			return ErrRowScanTarget
		}
		target = target.Elem()
	}
	return nil
}

// seal 业务作用：先关闭行映射准入，再等待已经进入的Scan实际退出，避免晚到扫描读取下一行或已关闭Rows。
// 参数说明：
// - requireScan：解码器正常成功时必须完成一次Scan；显式失败或异常退出不追加未映射原因。
// 返回：保留的首个映射失败或未映射拒绝；等待不另加期限，不把取消视为宿主Scanner已经结束。
func (s *rowState) seal(requireScan bool) error {
	s.mu.Lock()
	// 撤销资格先于等待，不能让尚未开始的后台Scan在下一行推进后取得旧行权限。
	s.active = false
	s.mu.Unlock()
	s.running.Wait()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cause == nil && requireScan && !s.used {
		s.cause = ErrRowNotScanned
	}
	s.rows = nil
	return s.cause
}

// decodeRow 业务作用：以不可逃逸的扫描接口交付当前行，解码成功前复验所有已进入扫描及失败事实。
// 参数说明：
// - rows：尚未推进下一行的原结果集，只由查询执行器拥有。
// - decode：同步业务映射函数，不得控制SQL或保留未经复制的驱动字节。
// 返回：完整业务行或保留原因；panic、Goexit沿原栈传播，收尾仍先封闭并等待实际扫描。
func decodeRow[T any](rows queryRows, decode func(Row) (T, error)) (value T, err error) {
	state := &rowState{
		rows:   rows,
		active: true,
	}
	returned := false
	defer func() {
		err = errors.Join(err, state.seal(returned && err == nil))
	}()
	value, err = decode(&rowReader{state: state})
	returned = true
	return value, err
}
