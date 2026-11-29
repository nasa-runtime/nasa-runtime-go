package natx

import (
	"math"
	"sync"
	"time"
)

// SQLiteConnectionWait 持有原文件型数据源的取池等待写入责任。
type SQLiteConnectionWait struct {
	state *connectionWaitObserverState
}

// NewSQLiteConnectionWaitObserver 业务作用：为文件型数据源创建独立的 SQLite 获取观测域，使其沿用统一的连接指标合同。
// 参数说明：
// - name：已经校验的原文件型数据源名称。
// - generation：文件型数据源生命周期的唯一进程代号。
// 返回：独立固定域的观察写入句柄；零代号或非法名称拒绝。该句柄不授予文件或 SQL 权限。
func NewSQLiteConnectionWaitObserver(name string, generation uint64) (*SQLiteConnectionWait, error) {
	if !validSourceName(name) || generation == 0 {
		return nil, ErrConnectionWaitObservationInvalid
	}
	return &SQLiteConnectionWait{state: &connectionWaitObserverState{
		sqlite: SourceIdentity{
			Name:       name,
			Driver:     "sqlite",
			Generation: generation,
		},
	}}, nil
}

// Observer 业务作用：从原文件型池只交付等待事实的读取能力。
// 参数说明: 无。
// 返回：原观察域独立句柄；零值拒绝，读取者不能向 SQLite 等待单元登记新尝试。
func (o *SQLiteConnectionWait) Observer() (*ConnectionWaitObserver, error) {
	if o == nil || o.state == nil {
		return nil, ErrConnectionWaitObservationInvalid
	}
	return &ConnectionWaitObserver{state: o.state}, nil
}

// metricIdentity 业务作用：以冻结的原拥有者区分实际 SQL 池或文件池，阻止统计因同名换代自动合并。
// 参数说明: 无。
// 返回：已绑定的原身份；未取得权威时返回零代号。
func (s *connectionWaitObserverState) metricIdentity() SourceIdentity {
	if s.source != nil {
		return s.source.identity
	}
	return s.sqlite
}

// BeginSQLiteAcquire 业务作用：为实际 SQLite 池入队和取用建立一次 Direct 等待观察。
// 参数说明: 无。
// 返回：唯一终态交付函数，使用原起点计算时长，重复交付幂等；其它后端或在途无法继续表示时拒绝。
func (o *SQLiteConnectionWait) BeginSQLiteAcquire() (func(ConnectionAcquireOutcome), error) {
	if o == nil || o.state == nil {
		return nil, ErrConnectionWaitObservationInvalid
	}
	cell := &o.state.cells[ConnectionPurposeDirect-1]
	cell.mu.Lock()
	if cell.open == math.MaxUint64 {
		// 无法表示新的实际等待时，在池入队前拒绝，避免归还把仍在执行的责任计数减小。
		cell.mu.Unlock()
		return nil, ErrConnectionWaitObservationInvalid
	}
	cell.open++
	cell.mu.Unlock()
	started := time.Now()
	var finished sync.Once
	return func(outcome ConnectionAcquireOutcome) {
		finished.Do(func() {
			if outcome < ConnectionAcquireOK || outcome > ConnectionAcquireOther {
				outcome = ConnectionAcquireOther
			}
			finishConnectionWaitObservation(cell, outcome, time.Since(started))
		})
	}, nil
}
