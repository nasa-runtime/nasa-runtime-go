// Package namigrate_core 提供有界迁移描述、冻结门禁设置及数据库历史差异裁决，不保存SQL正文或执行数据库动作。
package namigrate_core

import "time"

const MaxMigrationLockTimeoutMS uint64 = 365 * 24 * 60 * 60 * 1000
const MaxMigrations = 16384
const MaxChecksumBytes = 128
const MaxMetadataBytes = 4 << 20

type MigrationMode uint8

const (
	Disabled MigrationMode = iota + 1
	Validate
	Apply
)

// Valid 业务作用：只接受明确声明的迁移模式，Go零值不能自动关闭数据库启动门禁。
// 参数说明: 无。
// 返回：Disabled、Validate或Apply为true，其它整数为false。
func (m MigrationMode) Valid() bool {
	return m >= Disabled && m <= Apply
}

// String 业务作用：输出稳定运行模式供配置与观测使用，不从未知值推断可执行权限。
// 参数说明: 无。
// 返回：三个小写模式名，非法值为unconfirmed。
func (m MigrationMode) String() string {
	switch m {
	case Disabled:
		return "disabled"
	case Validate:
		return "validate"
	case Apply:
		return "apply"
	default:
		return "unconfirmed"
	}
}

// ParseMigrationMode 业务作用：按精确配置词汇读取迁移门禁，禁止空值或宽松归一化静默停用校验。
// 参数说明：
// - value：disabled、validate或apply的精确小写文本。
// 返回：明确模式；其它文本返回ErrInvalid，不trim、不猜测默认值。
func ParseMigrationMode(value string) (MigrationMode, error) {
	switch value {
	case "disabled":
		return Disabled, nil
	case "validate":
		return Validate, nil
	case "apply":
		return Apply, nil
	default:
		return 0, ErrInvalid
	}
}

type MigrationSettingsConfig struct {
	Mode          MigrationMode
	LockTimeoutMS uint64
	AllowDirty    bool
}

// MigrationSettings只冻结迁移门禁声明，锁、连接、catalog与DDL责任由后端适配器承担。
type MigrationSettings struct {
	state *migrationSettingsState
}

type migrationSettingsState struct {
	config MigrationSettingsConfig
}

type MigrationSettingsSnapshot struct {
	Valid         bool
	Mode          MigrationMode
	LockTimeoutMS uint64
	AllowDirty    bool
}

// DefaultMigrationSettings 业务作用：提供只读校验、30秒锁预算和禁止越过dirty记录的保守声明。
// 参数说明: 无。
// 返回：尚未安装的配置候选，不连接数据库、开放业务或决定迁移是否安全。
func DefaultMigrationSettings() MigrationSettingsConfig {
	return MigrationSettingsConfig{
		Mode:          Validate,
		LockTimeoutMS: 30000,
		AllowDirty:    false,
	}
}

// NewMigrationSettings 业务作用：在后端获取连接前冻结迁移模式与可表示等待预算，并禁止跳过未完成历史。
// 参数说明：
// - config：显式有效模式、0至一年锁等待毫秒；AllowDirty必须为false。
// 返回：不可变设置；dirty覆盖、越界预算或非法模式返回稳定拒绝，不创建计时器或后台执行者。
func NewMigrationSettings(config MigrationSettingsConfig) (*MigrationSettings, error) {
	if !config.Mode.Valid() {
		return nil, ErrInvalid
	}
	if config.AllowDirty {
		// 未完成记录没有通用续跑证据，模式为Disabled也不能把不安全声明当作有效配置。
		return nil, &MigrationError{kind: DirtyOverrideUnsupported}
	}
	if config.LockTimeoutMS > MaxMigrationLockTimeoutMS {
		return nil, &MigrationError{
			kind:    InvalidLockTimeout,
			timeout: config.LockTimeoutMS,
		}
	}
	return &MigrationSettings{state: &migrationSettingsState{config: config}}, nil
}

// Snapshot 业务作用：交付独立设置供后端收紧原预算，不开放修改原冻结声明的路径。
// 参数说明: 无。
// 返回：有效模式和等待声明；空或零值Valid为false。
func (s *MigrationSettings) Snapshot() MigrationSettingsSnapshot {
	if s == nil || s.state == nil {
		return MigrationSettingsSnapshot{}
	}
	return MigrationSettingsSnapshot{
		Valid:         true,
		Mode:          s.state.config.Mode,
		LockTimeoutMS: s.state.config.LockTimeoutMS,
		AllowDirty:    s.state.config.AllowDirty,
	}
}

// LockTimeBudget 业务作用：将已验证毫秒转换为安全时长，同时保留零值不追加锁截止的语义。
// 参数说明: 无。
// 返回：有效正预算及true；配置为零返回0和false，仍须保留父context；无效设置返回ErrInvalid。
func (s *MigrationSettings) LockTimeBudget() (time.Duration, bool, error) {
	if s == nil || s.state == nil {
		return 0, false, ErrInvalid
	}
	value := s.state.config.LockTimeoutMS
	return time.Duration(value) * time.Millisecond, value != 0, nil
}

// String 业务作用：保持设置诊断为固定摘要，不把配置候选误写成已经完成迁移。
// 参数说明: 无。
// 返回：固定设置类型摘要。
func (s MigrationSettings) String() string {
	return "namigrate_core.MigrationSettings"
}

// GoString 业务作用：详细格式化同样不输出候选内部状态。
// 参数说明: 无。
// 返回：固定类型摘要。
func (s MigrationSettings) GoString() string {
	return s.String()
}
