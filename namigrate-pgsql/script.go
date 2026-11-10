package namigrate_pgsql

import (
	"sort"

	"nasa/namigrate"
	core "nasa/namigrate-core"
)

type MigrationScript = namigrate.MigrationScript
type MigrationScriptConfig = namigrate.MigrationScriptConfig
type MigrationScriptSnapshot = namigrate.MigrationScriptSnapshot

// NewMigrationScript 业务作用：冻结迁移的原SQL、显式事务声明和SQLx SHA384，避免后端切换改变历史身份。
// 参数说明：
// - config：明确业务版本、描述和受信原SQL，遵守统一UTF8、NUL和长度边界。
// 返回：不可变脚本或稳定声明拒绝，不连接数据库、不解释正文注释或授予执行权限。
func NewMigrationScript(config MigrationScriptConfig) (*MigrationScript, error) {
	return namigrate.NewMigrationScript(config)
}

// freezeInputs 业务作用：隔离元数据与真实脚本两类声明，并冻结有界脚本身份及执行顺序。
// 参数说明：
// - embedded：不得与非空scripts同时提供的独立元数据。
// - scripts：调用期间不得修改的已构造脚本，最多16384项及16MiB正文与描述逻辑总量。
// 返回：独立元数据与升序脚本事实；非法、重复或超限拒绝，不执行SQL或把零值当成可应用脚本。
func freezeInputs(embedded []core.EmbeddedMigration, scripts []*MigrationScript) ([]core.EmbeddedMigration, []MigrationScriptSnapshot, error) {
	if len(embedded) != 0 && len(scripts) != 0 {
		return nil, nil, ErrInvalid
	}
	if len(scripts) > core.MaxMigrations {
		return nil, nil, migrationError(core.Capacity)
	}
	frozen := make([]MigrationScriptSnapshot, 0, len(scripts))
	if len(scripts) != 0 {
		embedded = make([]core.EmbeddedMigration, 0, len(scripts))
		bytes := 0
		for _, script := range scripts {
			facts := script.Snapshot()
			if !facts.Valid {
				return nil, nil, ErrInvalid
			}
			bytes += 32 + len(facts.Description) + len(facts.SQL)
			if bytes > namigrate.MaxMigrationScriptBytes {
				return nil, nil, migrationError(core.Capacity)
			}
			metadata, err := script.Metadata()
			if err != nil {
				return nil, nil, err
			}
			embedded = append(embedded, metadata)
			frozen = append(frozen, facts)
		}
	}
	if _, err := core.CompareMigrations(embedded, nil); err != nil {
		return nil, nil, err
	}
	metadata := make([]core.EmbeddedMigration, len(embedded))
	for i, m := range embedded {
		metadata[i] = m
		metadata[i].Checksum = append([]byte(nil), m.Checksum...)
	}
	sort.Slice(frozen, func(i, j int) bool {
		return frozen[i].Version < frozen[j].Version
	})
	return metadata, frozen, nil
}
