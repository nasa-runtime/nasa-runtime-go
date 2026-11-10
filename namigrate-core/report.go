package namigrate_core

// MigrationReport只承载后端声明的完成摘要，字段有效性不能代替原数据库执行和提交证据。
type MigrationReport struct {
	Mode     MigrationMode
	Embedded int
	Applied  int
}

// Valid 业务作用：拒绝自相矛盾的迁移摘要，防止零模式或只读模式被记成已执行DDL。
// 参数说明: 无。
// 返回：模式有效、计数有界且仅Apply可声明正应用数为true；不核验数据库事实。
func (r MigrationReport) Valid() bool {
	return r.Mode.Valid() && r.Embedded >= 0 && r.Embedded <= MaxMigrations && r.Applied >= 0 && r.Applied <= r.Embedded && (r.Mode == Apply || r.Applied == 0)
}
