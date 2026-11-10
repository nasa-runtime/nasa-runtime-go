package namigrate

import (
	"crypto/sha512"
	"strings"
	"unicode/utf8"

	core "nasa/namigrate-core"
)

const MaxMigrationSQLBytes = 1 << 20
const MaxMigrationDescriptionBytes = 1024
const MaxMigrationScriptBytes = 16 << 20

type MigrationScriptConfig struct {
	Version          int64
	Description      string
	SQL              string
	NonTransactional bool
}

// MigrationScript保存受信迁移正文及其原始字节摘要，普通诊断不展开SQL。
type MigrationScript struct {
	state *migrationScriptState
}

type migrationScriptState struct {
	version          int64
	description      string
	sql              string
	checksum         [48]byte
	nonTransactional bool
}

type MigrationScriptSnapshot struct {
	Valid            bool
	Version          int64
	Description      string
	SQL              string
	Checksum         []byte
	NonTransactional bool
}

// NewMigrationScript 业务作用：冻结受信迁移正文，并按SQLx原始UTF8字节计算SHA384用于核对已应用历史。
// 参数说明：
// - config：明确业务版本、1至1024字节描述、1至1MiB SQL及显式非事务声明；文本须为UTF8且不含NUL。
// 返回：不可变脚本；非法或超限拒绝，不trim、不拆分SQL、不连接数据库或授予执行权限。
func NewMigrationScript(config MigrationScriptConfig) (*MigrationScript, error) {
	if len(config.Description) == 0 || len(config.Description) > MaxMigrationDescriptionBytes || len(config.SQL) == 0 || len(config.SQL) > MaxMigrationSQLBytes || !utf8.ValidString(config.Description) || !utf8.ValidString(config.SQL) || strings.IndexByte(config.Description, 0) >= 0 || strings.IndexByte(config.SQL, 0) >= 0 {
		return nil, ErrInvalid
	}
	return &MigrationScript{state: &migrationScriptState{
		version:          config.Version,
		description:      strings.Clone(config.Description),
		sql:              strings.Clone(config.SQL),
		checksum:         sha512.Sum384([]byte(config.SQL)),
		nonTransactional: config.NonTransactional,
	}}, nil
}

// Snapshot 业务作用：向明确需要SQL的宿主交付冻结脚本事实，避免原摘要被观察者改写。
// 参数说明: 无。
// 返回：完整正文及独立摘要；空或零值Valid=false；本显式视图不适合写入普通诊断。
func (s *MigrationScript) Snapshot() MigrationScriptSnapshot {
	if s == nil || s.state == nil {
		return MigrationScriptSnapshot{}
	}
	return MigrationScriptSnapshot{
		Valid:            true,
		Version:          s.state.version,
		Description:      s.state.description,
		SQL:              s.state.sql,
		Checksum:         append([]byte(nil), s.state.checksum[:]...),
		NonTransactional: s.state.nonTransactional,
	}
}

// Metadata 业务作用：只交付历史核对所需版本与原正文摘要，不让校验门禁持有SQL或推断可逆执行能力。
// 参数说明: 无。
// 返回：有效脚本的独立描述，Transactional为NonTransactional的反值；空或零值返回ErrInvalid，不以空checksum代表有效迁移。
func (s *MigrationScript) Metadata() (core.EmbeddedMigration, error) {
	if s == nil || s.state == nil {
		return core.EmbeddedMigration{}, ErrInvalid
	}
	return core.EmbeddedMigration{
		Version:       s.state.version,
		Checksum:      append([]byte(nil), s.state.checksum[:]...),
		Transactional: !s.state.nonTransactional,
	}, nil
}

// String 业务作用：默认脚本诊断不输出SQL、描述、版本或摘要材料。
// 参数说明: 无。
// 返回：固定脚本类型摘要。
func (s MigrationScript) String() string {
	return "namigrate.MigrationScript"
}

// GoString 业务作用：详细格式化同样不开放迁移正文。
// 参数说明: 无。
// 返回：固定脚本类型摘要。
func (s MigrationScript) GoString() string {
	return s.String()
}

// migrationInputs 业务作用：把显式元数据或冻结脚本统一为独立历史声明，防止两套身份或无界脚本集合混入门禁。
// 参数说明：
// - embedded：宿主已经生成的原始元数据，不得与非空scripts同时提供。
// - scripts：受信不可变脚本集合，最多16384项、正文及描述逻辑总量最多16MiB。
// 返回：核心确认有效的独立元数据；非法、重复、总预算或双重声明拒绝，不保留SQL到只读门禁。
func migrationInputs(embedded []core.EmbeddedMigration, scripts []*MigrationScript) ([]core.EmbeddedMigration, error) {
	if len(embedded) != 0 && len(scripts) != 0 {
		return nil, ErrInvalid
	}
	if len(scripts) > core.MaxMigrations {
		return nil, migrationError(core.Capacity)
	}
	if len(scripts) != 0 {
		embedded = make([]core.EmbeddedMigration, 0, len(scripts))
		bytes := 0
		for _, script := range scripts {
			if script == nil || script.state == nil {
				return nil, ErrInvalid
			}
			bytes += 32 + len(script.state.sql) + len(script.state.description)
			if bytes > MaxMigrationScriptBytes {
				return nil, migrationError(core.Capacity)
			}
			metadata, err := script.Metadata()
			if err != nil {
				return nil, err
			}
			embedded = append(embedded, metadata)
		}
	}
	if _, err := core.CompareMigrations(embedded, nil); err != nil {
		return nil, err
	}
	frozen := make([]core.EmbeddedMigration, len(embedded))
	for i, m := range embedded {
		frozen[i] = m
		frozen[i].Checksum = append([]byte(nil), m.Checksum...)
	}
	return frozen, nil
}
