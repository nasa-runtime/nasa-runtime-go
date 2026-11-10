package namigrate_core

import (
	"bytes"
	"sort"
)

// EmbeddedMigration只携带业务迁移身份和摘要，不包含SQL正文或由文件名隐式推导的执行权限。
type EmbeddedMigration struct {
	Version       int64
	Checksum      []byte
	Reversible    bool
	Transactional bool
}

// AppliedMigration表示原catalog读取到的执行事实，Success=false始终作为未完成状态处理。
type AppliedMigration struct {
	Version  int64
	Checksum []byte
	Success  bool
}

// MigrationComparison只交付有界历史差异，零值缺少比较证据，不能开放启动或DDL执行。
type MigrationComparison struct {
	state *migrationComparisonState
}

type migrationComparisonState struct {
	pending []int64
	extra   []int64
	drift   *int64
	dirty   *int64
}

type MigrationComparisonSnapshot struct {
	Valid         bool
	Pending       []int64
	Extra         []int64
	ChecksumDrift *int64
	Dirty         *int64
}

// CompareMigrations 业务作用：比较无SQL正文的嵌入声明与原数据库历史，形成不可变且可用于门禁的确定性差异。
// 参数说明：
// - embedded：调用期间不得修改的迁移描述，版本唯一，checksum为1至128字节。
// - applied：调用期间不得修改的catalog事实，版本唯一，Success=false保留dirty证据。
// 返回：pending和extra升序、最小drift及dirty版本；每侧超16384项、总逻辑元数据超4MiB或含重复/非法摘要拒绝，不保留SQL或输入切片。
func CompareMigrations(embedded []EmbeddedMigration, applied []AppliedMigration) (*MigrationComparison, error) {
	if len(embedded) > MaxMigrations || len(applied) > MaxMigrations {
		return nil, &MigrationError{kind: Capacity}
	}
	metadataBytes := 0
	expected := make(map[int64][]byte, len(embedded))
	for _, migration := range embedded {
		if len(migration.Checksum) == 0 || len(migration.Checksum) > MaxChecksumBytes {
			return nil, &MigrationError{kind: InvalidMetadata}
		}
		if _, exists := expected[migration.Version]; exists {
			// 重复版本使声明不唯一，不能依赖输入顺序覆盖证据后批准后续数据库动作。
			return nil, &MigrationError{kind: InvalidMetadata}
		}
		metadataBytes += 32 + len(migration.Checksum)
		if metadataBytes > MaxMetadataBytes {
			return nil, &MigrationError{kind: Capacity}
		}
		expected[migration.Version] = migration.Checksum
	}
	actual := make(map[int64]AppliedMigration, len(applied))
	state := &migrationComparisonState{}
	for _, migration := range applied {
		if len(migration.Checksum) == 0 || len(migration.Checksum) > MaxChecksumBytes {
			return nil, &MigrationError{kind: InvalidMetadata}
		}
		if _, exists := actual[migration.Version]; exists {
			// catalog重复版本无法代表唯一执行事实，不能把一条成功记录用作掩盖其它状态的证据。
			return nil, &MigrationError{kind: InvalidMetadata}
		}
		metadataBytes += 32 + len(migration.Checksum)
		if metadataBytes > MaxMetadataBytes {
			return nil, &MigrationError{kind: Capacity}
		}
		actual[migration.Version] = migration
		if !migration.Success && (state.dirty == nil || migration.Version < *state.dirty) {
			value := migration.Version
			state.dirty = &value
		}
	}
	for version, checksum := range expected {
		migration, exists := actual[version]
		if !exists || !migration.Success {
			state.pending = append(state.pending, version)
		} else if !bytes.Equal(checksum, migration.Checksum) && (state.drift == nil || version < *state.drift) {
			value := version
			state.drift = &value
		}
	}
	for version, migration := range actual {
		if _, exists := expected[version]; migration.Success && !exists {
			state.extra = append(state.extra, version)
		}
	}
	sort.Slice(state.pending, func(i, j int) bool {
		return state.pending[i] < state.pending[j]
	})
	sort.Slice(state.extra, func(i, j int) bool {
		return state.extra[i] < state.extra[j]
	})
	return &MigrationComparison{state: state}, nil
}

// Snapshot 业务作用：交付独立有序差异，避免外部修改列表或指针绕过原比较门禁。
// 参数说明: 无。
// 返回：完整有效差异；空或零值Valid=false，不推断数据库已经一致。
func (c *MigrationComparison) Snapshot() MigrationComparisonSnapshot {
	if c == nil || c.state == nil {
		return MigrationComparisonSnapshot{}
	}
	return MigrationComparisonSnapshot{
		Valid:         true,
		Pending:       append([]int64{}, c.state.pending...),
		Extra:         append([]int64{}, c.state.extra...),
		ChecksumDrift: cloneVersion(c.state.drift),
		Dirty:         cloneVersion(c.state.dirty),
	}
}

// cloneVersion 业务作用：隔离可空业务迁移版本指针，保证观察者无法改变原门禁证据。
// 参数说明：
// - value：可为空的真实迁移版本。
// 返回：独立副本或nil，不规范化零值和负版本。
func cloneVersion(value *int64) *int64 {
	if value == nil {
		return nil
	}
	cloned := *value
	return &cloned
}

// IsClean 业务作用：只在实际完成比较且所有差异均为空时声明当前元数据一致。
// 参数说明: 无。
// 返回：有效且没有pending、extra、drift、dirty为true；零值始终false，不证明真实数据库未变化。
func (c *MigrationComparison) IsClean() bool {
	return c != nil && c.state != nil && len(c.state.pending) == 0 && len(c.state.extra) == 0 && c.state.drift == nil && c.state.dirty == nil
}

// EnsureApplicable 业务作用：在应用未决脚本前按dirty、checksum drift、extra顺序阻断不可信历史。
// 参数说明：
// - ignoreExtra：宿主是否明确接受源声明之外的成功历史，不允许绕过dirty或drift。
// 返回：已有历史允许继续为nil；pending留给后端执行，零值或任一受保护差异返回稳定错误。
func (c *MigrationComparison) EnsureApplicable(ignoreExtra bool) error {
	if c == nil || c.state == nil {
		// 零值没有完成比较的证据，空列表不能被提升为可以执行DDL的批准。
		return &MigrationError{kind: InvalidMetadata}
	}
	s := c.state
	if s.dirty != nil {
		// 未完成历史始终阻断，后续追加迁移不能代替核实当前数据库究竟已执行到哪一步。
		return &MigrationError{
			kind:    Dirty,
			version: cloneVersion(s.dirty),
		}
	}
	if s.drift != nil {
		// 已应用摘要发生变化时不能继续扩展历史，必须保留原内容与数据库状态冲突的证据。
		return &MigrationError{
			kind:    ChecksumMismatch,
			version: cloneVersion(s.drift),
		}
	}
	if !ignoreExtra && len(s.extra) != 0 {
		return &MigrationError{
			kind:     Extra,
			versions: append([]int64(nil), s.extra...),
		}
	}
	return nil
}

// EnsureValid 业务作用：执行只读启动校验，在已有历史门禁通过后继续阻断尚未应用的声明。
// 参数说明：
// - ignoreExtra：只允许明确忽略extra成功历史，不忽略其它差异。
// 返回：dirty、drift、extra、pending按顺序裁决，全部通过才nil，不执行迁移或重写catalog。
func (c *MigrationComparison) EnsureValid(ignoreExtra bool) error {
	if err := c.EnsureApplicable(ignoreExtra); err != nil {
		return err
	}
	if len(c.state.pending) != 0 {
		return &MigrationError{
			kind:     Pending,
			versions: append([]int64(nil), c.state.pending...),
		}
	}
	return nil
}

// String 业务作用：保持比较对象默认诊断不展开数据库历史或错误材料。
// 参数说明: 无。
// 返回：固定比较类型摘要。
func (c MigrationComparison) String() string {
	return "namigrate_core.MigrationComparison"
}

// GoString 业务作用：详细格式化同样只描述比较对象类型。
// 参数说明: 无。
// 返回：固定类型摘要。
func (c MigrationComparison) GoString() string {
	return c.String()
}
