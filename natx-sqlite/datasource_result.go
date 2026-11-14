package natxsqlite

// boundSourceStatement 业务作用：把当前原来源的业务结果硬上限叠加到独立执行计划，禁止较宽语句或事务连接绕过固定来源容量。
// 参数说明：
// - source：原不可变来源状态，零入口仍由调用方统一拒绝。
// - plan：原冻结业务SQL、流或只读资格检查计划，不包含内部迁移及维护执行。
// 返回：仅缩小行与逻辑复制字节预算的私有副本，不改写原Statement；缺失来源或计划时原样交还以保留既有拒绝责任。
func boundSourceStatement(source *dataSourceState, plan *statementState) *statementState {
	if source == nil || plan == nil {
		return plan
	}
	bounded := *plan
	bounded.options.MaxRows = min(plan.options.MaxRows, source.options.MaxResultRows)
	bounded.options.MaxBytes = min(plan.options.MaxBytes, source.options.MaxResultBytes)
	return &bounded
}
