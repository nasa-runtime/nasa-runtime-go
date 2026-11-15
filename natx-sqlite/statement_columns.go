package natxsqlite

// NewStatementWithResultColumns 业务作用：冻结完整语句及精确结果列数合同，在首次真实step前核对空结果与写返回的形状。
// 参数说明：
// - sql：与NewStatement相同的完整单语句候选，仍由原生编译核对权限及边界。
// - values：原显式有序绑定，BLOB独立复制且不调用宿主转换。
// - options：原写入声明、总预算及累计结果上限，不因列数声明扩大权限。
// - columns：预期精确列数，范围零至MaxStatementColumns；零同样必须匹配，不表示停用检查。
// 返回：未执行的不可变计划；非法列数拒绝，其它声明沿NewStatement门禁。实际不匹配为ErrStatementColumns，尚未step、写入或交付行；原NewStatement不要求精确列数。
func NewStatementWithResultColumns(sql string, values []SQLValue, options StatementOptions, columns int) (*Statement, error) {
	if columns < 0 || columns > MaxStatementColumns {
		return nil, ErrStatementColumns
	}
	statement, err := NewStatement(sql, values, options)
	if err != nil {
		return nil, err
	}
	statement.state.checkColumns = true
	statement.state.resultColumns = columns
	return statement, nil
}
