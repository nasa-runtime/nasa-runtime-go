package natxsqlite

import (
	"context"
	"time"
)

// StatementReport 只表达本条业务SQL的原生执行窗口，不证明结果交付、事务提交或资源关闭。
type StatementReport struct {
	Attempted       bool
	StepStarted     bool
	NativeReturned  bool
	ColumnsRejected bool
	NativeDuration  time.Duration
	Outcome         StatementOutcome
	FailureCode     uint32
}

type statementEvidence struct {
	started        time.Time
	report         StatementReport
	observer       *statementObserverState
	constraintCode uint32
	observed       bool
	stream         *streamPlan
}

// RunIntoReport 业务作用：在原连接执行责任实际退出时交付本条SQL的原生入场事实，不靠错误链推断是否尝试。
// 参数说明：
// - ctx：与Run相同的原请求取消和固定期限。
// - statement：原冻结SQL与完整预算。
// - report：本次调用独占的非nil输出位置，调用及异常展开结束前不得共享或并发访问。
// 返回：与Run相同的结果和错误；报告先清零，异常展开也保留已发生的原生事实，nil输出按无效语句拒绝。
func (o *ConnectionOwner) RunIntoReport(ctx context.Context, statement *Statement, report *StatementReport) (*SQLResult, error) {
	if report == nil {
		statement = nil
	}
	return o.runStatement(ctx, statement, nil, nil, report, nil)
}

// RunIntoReport 业务作用：保留原借用及事务资格，同时向适配器交付不会授予SQL权限的单次原生执行证据。
// 参数说明：
// - ctx：原回调context及其派生context，不得延长原预算。
// - statement：原冻结计划。
// - report：本次独占的非nil输出位置，真实返回或异常展开完成前不得读写或复用。
// 返回：原Run结果与错误；未进入业务编译时报告为零，nil输出仍在原借用内保留失败，吞错不能恢复提交资格。
func (c *Connection) RunIntoReport(ctx context.Context, statement *Statement, report *StatementReport) (*SQLResult, error) {
	if report == nil {
		statement = nil
	}
	return c.runStatement(ctx, statement, report, nil)
}

// RunIntoReport 业务作用：在原来源执行、取池或环境事务路径中保留同一条SQL的实际原生入场事实。
// 参数说明：
// - ctx：原请求与事务context，不得更换物理来源。
// - statement：原冻结计划与完整预算。
// - report：本次独占的非nil输出位置，真实退出前不得共享或访问。
// 返回：原Run结果和错误；资格、取池或编译前拒绝不构成尝试，晚取消或日志异常不会抹去实际原生执行事实。
func (s *DataSource) RunIntoReport(ctx context.Context, statement *Statement, report *StatementReport) (*SQLResult, error) {
	if report == nil {
		statement = nil
	}
	return s.runStatement(ctx, statement, report, nil)
}

// begin 业务作用：紧邻本条业务SQL首次实际prepare调用记录入场，不把连接控制检查或取池当成数据库尝试。
// 参数说明: 无。
// 返回：仅首次记录单调开始点，不调用宿主、日志或取得任何执行权。
func (e *statementEvidence) begin() {
	if e != nil && !e.report.Attempted {
		e.started = time.Now()
		e.report.Attempted = true
		if e.observer != nil {
			e.observed = e.observer.begin()
		}
	}
}

// finish 业务作用：在原生执行及其全部defer退出后固定本次窗口耗时，不把外层宿主检查或日志计入原生时间。
// 参数说明：
// - returned：原生执行函数是否正常返回，错误返回仍为true，异常展开为false。
// - outcome：已由受信原生边界裁决的固定终态，不查询任意宿主错误。
// - result：原生完整成功的结果候选，外层交付仍可因迟到预算或身份失败拒绝。
// 返回：只更新已经实际prepare的报告；终态与原统计采用同一裁决，没有尝试仍保持全零，不证明外层交付或提交。
func (e *statementEvidence) finish(returned bool, outcome StatementOutcome, result *SQLResult) {
	if e != nil && e.report.Attempted {
		e.report.NativeReturned = returned
		e.report.NativeDuration = max(0, time.Since(e.started))
		e.report.Outcome = outcome
		if e.observed {
			code := e.report.FailureCode
			if e.constraintCode != 0 {
				code = e.constraintCode
			}
			e.observer.finish(outcome, uint64(e.report.NativeDuration), code, result, e.stream.resultRows(result))
		}
	}
}
