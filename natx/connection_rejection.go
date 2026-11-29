package natx

import (
	"errors"
	"math"
	"sync"
)

const ConnectionRejectionCount = 7

var ErrConnectionRejectionInvalid = errors.New("natx: invalid connection rejection observation")

// ConnectionRejection 表示连接发放之前的固定拒绝，不代表数据库执行或获取连接失败。
type ConnectionRejection uint8

const (
	ConnectionRejectionTxRequired ConnectionRejection = iota + 1
	ConnectionRejectionTxForbidden
	ConnectionRejectionCrossDatasource
	ConnectionRejectionCrossDriver
	ConnectionRejectionUnknownDatasource
	ConnectionRejectionRegistryUnavailable
	ConnectionRejectionTxConnectionBusy
)

type connectionRejectionCell struct {
	mu        sync.Mutex
	rejected  uint64
	saturated bool
}

type ConnectionRejectionSnapshot struct {
	Source    SourceIdentity
	Reason    ConnectionRejection
	Rejected  uint64
	Saturated bool
}

// String 业务作用：将连接发放前拒绝投影到固定协议标签，禁止错误正文或请求字段扩张原因域。
// 参数说明: 无。
// 返回：七个固定reason之一，未知值返回invalid，不格式化外部错误或来源材料。
func (r ConnectionRejection) String() string {
	if r < ConnectionRejectionTxRequired || r > ConnectionRejectionTxConnectionBusy {
		return "invalid"
	}
	return [...]string{
		"tx_required",
		"tx_forbidden",
		"cross_datasource",
		"cross_driver",
		"unknown_datasource",
		"registry_unavailable",
		"tx_connection_busy",
	}[r-1]
}

// Reject 业务作用：为连接权威已经决定的执行前拒绝增加固定计数，不把拒绝伪装为取池或SQL尝试。
// 参数说明：
// - source：本次拒绝所属的原Source，公开名称或相同代际描述不能替代私有来源身份。
// - reason：权威边界明确给出的七个固定分类之一，不从错误文本推断。
// 返回：原观察域对应计数增加一次；身份或分类无效时不改变任何单元，计数溢出饱和，不执行拒绝、日志或SQL本身。
func (o *ConnectionWaitObserver) Reject(source *Source, reason ConnectionRejection) error {
	if o.ValidateSource(source) != nil || reason < ConnectionRejectionTxRequired || reason > ConnectionRejectionTxConnectionBusy {
		return ErrConnectionRejectionInvalid
	}
	cell := &o.state.rejections[reason-1]
	cell.mu.Lock()
	if cell.rejected == math.MaxUint64 {
		cell.saturated = true
	} else {
		cell.rejected++
	}
	cell.mu.Unlock()
	return nil
}

// Rejections 业务作用：读取原观察域的七个有界执行前拒绝单元，与获取结果及SQL终态分别观察。
// 参数说明: 无。
// 返回：固定顺序的独立快照，包含零值和饱和事实；零观察域拒绝，单元内自洽、跨单元不承诺同时，不读取连接或错误。
func (o *ConnectionWaitObserver) Rejections() ([]ConnectionRejectionSnapshot, error) {
	if o == nil || o.state == nil {
		return nil, ErrConnectionRejectionInvalid
	}
	state := o.state
	identity := state.metricIdentity()
	if identity.Generation == 0 {
		return nil, ErrConnectionRejectionInvalid
	}
	result := make([]ConnectionRejectionSnapshot, ConnectionRejectionCount)
	for index := range state.rejections {
		cell := &state.rejections[index]
		cell.mu.Lock()
		result[index] = ConnectionRejectionSnapshot{
			Source:    identity,
			Reason:    ConnectionRejection(index + 1),
			Rejected:  cell.rejected,
			Saturated: cell.saturated,
		}
		cell.mu.Unlock()
	}
	return result, nil
}

// connectionSourceRejection 业务作用：在原私有来源已经确认不符后区分命名来源与已知后端拒绝，不按SDK名称猜测后端。
// 参数说明：
// - original：原事务冻结的命名来源，默认池事务为nil。
// - requested：本次目标原来源。
// 返回：两端已知且不同规范后端时CrossDriver，其它已确认身份不符为CrossDatasource；不执行权威门禁或读取错误。
func connectionSourceRejection(original, requested *sourceState) ConnectionRejection {
	if original != nil && requested != nil {
		left, leftKnown := connectionMetricDriver(original.identity.Driver)
		right, rightKnown := connectionMetricDriver(requested.identity.Driver)
		if leftKnown && rightKnown && left != right {
			return ConnectionRejectionCrossDriver
		}
	}
	return ConnectionRejectionCrossDatasource
}
