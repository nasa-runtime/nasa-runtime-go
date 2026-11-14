package natxsqlite

import (
	"context"
	"errors"
	"log/slog"
)

var ErrInspection = errors.New("natx-sqlite: database inspection failed")
var ErrInspectionIntegrity = errors.New("natx-sqlite: database integrity inspection rejected")
var ErrInspectionForeignKey = errors.New("natx-sqlite: foreign key inspection rejected")
var ErrInspectionVersion = errors.New("natx-sqlite: schema identity unavailable")

type DatabaseInspection struct {
	UserVersion uint32
}

type InspectionError struct {
	Completed  bool
	NativeCode int32
	cause      error
}

type inspectionBackend interface {
	// inspect 业务作用：在原连接独占窗口执行固定物理、外键与schema标识检查，不授予任意PRAGMA权。
	// 参数说明：
	// - budget：固定检查期限、取消与原连接身份。
	// - effects：原生开始、完成与状态码证据。
	// 返回：全部固定检查通过才返回标识，失败不交付部分检查结果或原始行材料。
	inspect(budget statementBudget, effects *checkpointState) (*DatabaseInspection, error)
}

// Error 业务作用：检查失败默认展示不展开数据库行、schema文本、路径或宿主错误材料。
// 参数说明: 无。
// 返回：固定摘要，原生有效完成由显式字段表达。
func (e *InspectionError) Error() string {
	return "natx-sqlite: database inspection failed"
}

// GoString 业务作用：详细格式化同样保持检查材料私有。
// 参数说明: 无。
// 返回：固定摘要。
func (e *InspectionError) GoString() string {
	return e.Error()
}

// LogValue 业务作用：日志不自动遍历检查原因或schema材料。
// 参数说明: 无。
// 返回：固定摘要。
func (e *InspectionError) LogValue() slog.Value {
	return slog.StringValue(e.Error())
}

// Unwrap 业务作用：业务可显式识别固定检查失败或取消，不通过原始数据库文本裁决。
// 参数说明: 无。
// 返回：固定原因，nil接收者为nil。
func (e *InspectionError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

// Inspect 业务作用：由来源owner有界检查物理结构、外键完整性并读取schema标识，供启动与受控维护裁决。
// 参数说明：
// - ctx：检查门、取池、原生、采样与日志共用的独立context；受管SQL域拒绝并保留原域失败。
// 返回：quick_check唯一ok、外键检查无行且user_version为uint32时交付报告；失败不交付部分证据，结构或约束失证停止来源。
func (o *DataSourceOwner) Inspect(ctx context.Context) (*DatabaseInspection, error) {
	report := &DatabaseInspection{}
	_, err := o.maintain(ctx, CheckpointPassive, report, nil, nil, nil)
	if failure, exists := err.(*CheckpointError); exists {
		return nil, &InspectionError{
			Completed:  failure.Completed,
			NativeCode: failure.NativeCode,
			cause:      failure.cause,
		}
	}
	if err != nil {
		return nil, err
	}
	return report, nil
}
