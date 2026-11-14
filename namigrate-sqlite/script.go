// Package namigratesqlite 提供有界SQLite事务迁移计划、原文SQLx SHA384、严格历史前缀比较与同源原生整批迁移运行门禁。
package namigratesqlite

import (
	"crypto/sha512"
	"errors"
	"strings"
	"unicode/utf8"

	core "nasa/namigrate-core"
)

const MaxMigrationSQLBytes = 1 << 20
const MaxMigrationDescriptionBytes = 1024
const MaxMigrationScriptBytes = 16 << 20
const MaxMigrations = 1024

var ErrInvalid = errors.New("namigrate-sqlite: invalid migration declaration")
var ErrHistory = errors.New("namigrate-sqlite: invalid migration history")
var ErrHistoryPrefix = errors.New("namigrate-sqlite: history is not a plan prefix")

type MigrationScriptConfig struct {
	Version          int64
	Description      string
	SQL              string
	NonTransactional bool
}

// MigrationScript固定受信原文及SQLx SHA384，不授予SQL执行或事务控制权限。
type MigrationScript struct {
	state *migrationScriptState
}

type migrationScriptState struct {
	version     int64
	description string
	sql         string
	checksum    [48]byte
}

type MigrationScriptSnapshot struct {
	Valid       bool
	Version     int64
	Description string
	SQL         string
	Checksum    []byte
}

// NewMigrationScript 业务作用：冻结SQLite事务迁移的明确业务版本与受信正文，按SQLx原始UTF8字节计算SHA384。
// 参数说明：
// - config：Version为正int64，描述1至1024字节、SQL为1至1MiB，两者须合法UTF8且无NUL；NonTransactional必须为false。
// 返回：不可变脚本；不trim、不解析或准备SQL、不扫描文件及连接数据库，声明事务性不代表脚本已经获得执行权限。
func NewMigrationScript(config MigrationScriptConfig) (*MigrationScript, error) {
	if config.Version <= 0 || len(config.Description) == 0 || len(config.Description) > MaxMigrationDescriptionBytes || len(config.SQL) == 0 || len(config.SQL) > MaxMigrationSQLBytes || !utf8.ValidString(config.Description) || !utf8.ValidString(config.SQL) || strings.IndexByte(config.Description, 0) >= 0 || strings.IndexByte(config.SQL, 0) >= 0 {
		return nil, ErrInvalid
	}
	if config.NonTransactional {
		// SQLite整批迁移必须由同一物理事务承担，不能以声明选项取消历史与业务DDL的共同提交边界。
		return nil, migrationError(core.NonTransactionalEvidenceRequired, &config.Version)
	}
	return &MigrationScript{state: &migrationScriptState{
		version:     config.Version,
		description: strings.Clone(config.Description),
		sql:         strings.Clone(config.SQL),
		checksum:    sha512.Sum384([]byte(config.SQL)),
	}}, nil
}

// Snapshot 业务作用：向显式需要正文的宿主交付原脚本事实，观察副本不能更换已冻结的执行正文或摘要。
// 参数说明: 无。
// 返回：有效脚本的完整原文与独立48字节摘要；零值Valid=false，该显式视图不应写入普通日志。
func (s *MigrationScript) Snapshot() MigrationScriptSnapshot {
	if s == nil || s.state == nil {
		return MigrationScriptSnapshot{}
	}
	return MigrationScriptSnapshot{
		Valid:       true,
		Version:     s.state.version,
		Description: s.state.description,
		SQL:         s.state.sql,
		Checksum:    append([]byte(nil), s.state.checksum[:]...),
	}
}

// Metadata 业务作用：交付原SQLite业务版本与正文摘要用于历史比较，不把正文或可逆执行权限混入核心元数据。
// 参数说明: 无。
// 返回：独立checksum、Transactional=true、Reversible=false；零值拒绝，不证明数据库已经执行。
func (s *MigrationScript) Metadata() (core.EmbeddedMigration, error) {
	if s == nil || s.state == nil {
		return core.EmbeddedMigration{}, ErrInvalid
	}
	return scriptMetadata(s.state), nil
}

// scriptMetadata 业务作用：从本包原不可变脚本交付不含正文的独立比较身份。
// 参数说明：
// - script：已经按原文及SQLite事务合同构造的私有状态。
// 返回：原业务版本、独立SHA384及固定事务属性，不授予执行或回滚能力。
func scriptMetadata(script *migrationScriptState) core.EmbeddedMigration {
	return core.EmbeddedMigration{
		Version:       script.version,
		Checksum:      append([]byte(nil), script.checksum[:]...),
		Transactional: true,
	}
}

// migrationError 业务作用：交付核心已有的有界迁移分类，不用脚本正文或任意宿主错误推断执行事实。
// 参数说明：
// - kind：本包固定的容量或非事务拒绝类别。
// - version：只有非事务拒绝携带原业务版本，其它类别为nil。
// 返回：完整固定错误；字段组合不成立时拒绝为ErrInvalid，无数据库副作用。
func migrationError(kind core.MigrationErrorKind, version *int64) error {
	failure, err := core.NewMigrationError(core.MigrationErrorDetails{
		Kind:    kind,
		Version: version,
	}, nil)
	if err != nil {
		return ErrInvalid
	}
	return failure
}

// String 业务作用：默认脚本格式化不展开SQL、描述、业务版本或摘要。
// 参数说明: 无。
// 返回：固定类型摘要。
func (s MigrationScript) String() string {
	return "namigrate-sqlite.MigrationScript"
}

// GoString 业务作用：调试格式保持脚本正文和历史身份封闭。
// 参数说明: 无。
// 返回：固定类型摘要。
func (s MigrationScript) GoString() string {
	return s.String()
}
