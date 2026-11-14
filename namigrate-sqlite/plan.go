package namigratesqlite

import (
	core "nasa/namigrate-core"
	"nasa/natx-sqlite"
)

// MigrationPlan仅固定原脚本及严格顺序，不持有数据源、文件或执行权限。
type MigrationPlan struct {
	state *migrationPlanState
}

type migrationPlanState struct {
	scripts []*migrationScriptState
	native  *natxsqlite.MigrationBatch
}

// NewMigrationPlan 业务作用：在任何数据库动作前冻结有界正序事务脚本，阻止重复、回插或无界正文成为执行声明。
// 参数说明：
// - scripts：原已准备脚本，业务版本必须严格递增，最多1024项、SQL原文累计最多16MiB；输入在调用期间须稳定。
// 返回：包括空计划在内的不可变声明；零值脚本、顺序或容量非法拒绝，不重新解释文件名或执行SQL。
func NewMigrationPlan(scripts []*MigrationScript) (*MigrationPlan, error) {
	if len(scripts) > MaxMigrations {
		return nil, migrationError(core.Capacity, nil)
	}
	frozen := make([]*migrationScriptState, 0, len(scripts))
	bytes := 0
	var previous int64
	for _, script := range scripts {
		if script == nil || script.state == nil || script.state.version <= previous {
			return nil, ErrInvalid
		}
		if len(script.state.sql) > MaxMigrationScriptBytes-bytes {
			return nil, migrationError(core.Capacity, nil)
		}
		bytes += len(script.state.sql)
		previous = script.state.version
		frozen = append(frozen, script.state)
	}
	definitions := make([]natxsqlite.MigrationDefinition, len(frozen))
	for index, script := range frozen {
		definitions[index] = natxsqlite.MigrationDefinition{
			Version:     script.version,
			Description: script.description,
			SQL:         script.sql,
		}
	}
	batch, err := natxsqlite.NewMigrationBatch(definitions)
	if err != nil {
		return nil, ErrInvalid
	}
	return &MigrationPlan{state: &migrationPlanState{
		scripts: frozen,
		native:  batch,
	}}, nil
}

// Metadata 业务作用：交付原迁移计划的有序比较身份，不向只读门禁传播SQL正文。
// 参数说明: 无。
// 返回：每条均有独立SHA384的完整元数据，合法空计划返回空切片；零值计划拒绝，不推断数据库状态。
func (p *MigrationPlan) Metadata() ([]core.EmbeddedMigration, error) {
	if p == nil || p.state == nil {
		return nil, ErrInvalid
	}
	metadata := make([]core.EmbeddedMigration, len(p.state.scripts))
	for index, script := range p.state.scripts {
		metadata[index] = scriptMetadata(script)
	}
	return metadata, nil
}

// CheckHistory 业务作用：先按原SQLite历史形状及核心dirty、drift、extra门禁核对，再要求成功历史是原计划的连续前缀。
// 参数说明：
// - applied：已读取的有序历史，最多1024项，版本为严格递增正数、checksum恰好48字节；调用期间不得修改，不代替实际数据库布局核验。
// 返回：已有历史完整可接续时交付不可变核心比较，pending仍可存在且不授予执行权；EnsureValid(false)可继续拒绝pending，无数据库IO或历史写入。
func (p *MigrationPlan) CheckHistory(applied []core.AppliedMigration) (*core.MigrationComparison, error) {
	metadata, err := p.Metadata()
	if err != nil {
		return nil, err
	}
	if len(applied) > MaxMigrations {
		return nil, migrationError(core.Capacity, nil)
	}
	var previous int64
	for _, record := range applied {
		if record.Version <= previous || len(record.Checksum) != 48 {
			return nil, ErrHistory
		}
		previous = record.Version
	}
	comparison, err := core.CompareMigrations(metadata, applied)
	if err != nil {
		return nil, err
	}
	if err := comparison.EnsureApplicable(false); err != nil {
		return nil, err
	}
	for index, record := range applied {
		// 较新的成功记录不能许可在其前面补插旧脚本；数据库可能已按不同顺序演进，集合相等不足以授权接续。
		if index >= len(metadata) || record.Version != metadata[index].Version {
			return nil, ErrHistoryPrefix
		}
	}
	return comparison, nil
}

// String 业务作用：默认计划格式化不展开脚本、历史身份或数据库材料。
// 参数说明: 无。
// 返回：固定计划类型摘要，不代表校验或执行成功。
func (p MigrationPlan) String() string {
	return "namigrate-sqlite.MigrationPlan"
}

// GoString 业务作用：详细格式保持计划内容封闭。
// 参数说明: 无。
// 返回：固定类型摘要。
func (p MigrationPlan) GoString() string {
	return p.String()
}
