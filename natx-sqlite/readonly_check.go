package natxsqlite

import (
	"context"
	"log/slog"

	"nasa/nalog"
)

var readonlyStatementFaults [2]nalog.EventGate
var readonlyBorrowFault nalog.EventGate
var readonlySourceFault nalog.EventGate

// ReadOnlyInfo描述本次真实原生只读资格检查的独立元数据，不授予后续执行或缓存交付权限。
type ReadOnlyInfo struct {
	Columns      []string
	BindingCount int
}

// CheckReadOnly 业务作用：在原独立连接责任内编译和绑定冻结SQL并确认原生只读，不执行step或返回业务行。
// 参数说明：
// - ctx：原请求取消与期限，仍受原连接准入及Statement.Timeout限制。
// - statement：原冻结计划，检查强制只读权限而不使用Write声明授予写入。
// - report：可选本次独占原生报告，真实退出前不得共享，nil不要求报告。
// 返回：完整校验及最后身份、预算成立才交付独立列与参数数目；失败无元数据，报告可保留实际编译证据且StepStarted始终false。
func (o *ConnectionOwner) CheckReadOnly(ctx context.Context, statement *Statement, report *StatementReport) (*ReadOnlyInfo, error) {
	plan := readonlyPlan(statement)
	result, err := o.runStatement(ctx, plan, nil, nil, report, nil)
	return readonlyInfo(plan, result, err)
}

// CheckReadOnly 业务作用：在原借用或事务执行权限内核对只读SQL，任何拒绝仍保留原域失败，吞错不能恢复提交。
// 参数说明：
// - ctx：回调收到或保留原标记的派生context。
// - statement：原冻结计划，原生重新核对完整绑定、单语句、权限及列预算，不执行查询。
// - report：可选本次独占报告，调用和异常展开退出前不得读写或复用。
// 返回：本次独立只读元数据或原固定失败；不保留原生statement，不恢复旧句柄或授予后续调用权限。
func (c *Connection) CheckReadOnly(ctx context.Context, statement *Statement, report *StatementReport) (*ReadOnlyInfo, error) {
	plan := readonlyPlan(statement)
	result, err := c.runStatement(ctx, plan, report, nil)
	return readonlyInfo(plan, result, err)
}

// CheckReadOnly 业务作用：沿原来源取池或同源环境事务路径确认当前SQL的原生只读资格，不把资格检查冒充查询执行。
// 参数说明：
// - ctx：原请求与事务身份，跨源、普通借用或其它后端不能退回独立池。
// - statement：原冻结SQL与绑定，nil或零值在原责任登记后拒绝并保护已识别事务。
// - report：可选本次独占原生事实输出，未尝试保持全零，异常展开同样保留实际证据。
// 返回：当前完整检查及来源最后复验成立才有元数据；检查可能准备但永不step，无隐式事务或可复用缓存许可。
func (s *DataSource) CheckReadOnly(ctx context.Context, statement *Statement, report *StatementReport) (*ReadOnlyInfo, error) {
	plan := readonlyPlan(statement)
	result, err := s.runStatement(ctx, plan, report, nil)
	return readonlyInfo(plan, result, err)
}

// readonlyPlan 业务作用：在任何宿主context方法之前固定原计划，并仅缩小到编译只读检查权限。
// 参数说明：
// - statement：原不可变计划句柄，可为nil或零值。
// 返回：仅内部使用的独立检查计划，冻结值图继续只读共享；缺失为nil，让原Source或借用入口保留失败责任。
func readonlyPlan(statement *Statement) *Statement {
	if statement == nil || statement.state == nil {
		return nil
	}
	plan := *statement.state
	plan.options.Write = false
	plan.readonlyCheck = true
	return &Statement{state: &plan}
}

// readonlyInfo 业务作用：从已经完整收口的检查结果交付独立Go元数据，不在原责任归还后执行新的资格门禁或IO。
// 参数说明：
// - plan：本次实际使用的冻结检查计划。
// - result：原生检查及全部来源复验通过后的独立元数据。
// - err：原执行域已经保留的失败，不访问其方法或错误链。
// 返回：失败原样返回且无部分元数据；成功交付本条列副本与固定绑定数，不能据此绕过后续执行资格。
func readonlyInfo(plan *Statement, result *SQLResult, err error) (*ReadOnlyInfo, error) {
	if err != nil {
		return nil, err
	}
	return &ReadOnlyInfo{
		Columns:      result.Columns,
		BindingCount: len(plan.state.values),
	}, nil
}

// String 业务作用：默认格式化不展开可能含业务材料的SQL列名。
// 参数说明: 无。
// 返回：固定类型摘要。
func (info ReadOnlyInfo) String() string {
	return "natxsqlite.ReadOnlyInfo"
}

// GoString 业务作用：详细格式化也保持只读元数据材料私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (info ReadOnlyInfo) GoString() string {
	return info.String()
}

// LogValue 业务作用：结构化日志不隐式公开列名或参数内容。
// 参数说明: 无。
// 返回：固定类型文本。
func (info ReadOnlyInfo) LogValue() slog.Value {
	return slog.StringValue(info.String())
}
