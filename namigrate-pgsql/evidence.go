package namigrate_pgsql

import (
	"context"
	"errors"
	"reflect"
	"time"

	core "nasa/namigrate-core"
	"nasa/natx"
)

var ErrEvidenceState = errors.New("namigrate-pgsql: migration completion evidence state unconfirmed")

type NonTransactionalState uint8

const (
	EvidenceIndeterminate NonTransactionalState = iota + 1
	EvidenceExecutable
	EvidenceComplete
)

type MigrationCompletionProbe interface {
	// Inspect 业务作用：只读核实该版本全部目标状态，区分完整、可安全执行与不可决定的现场。
	// 参数说明：
	// - ctx：当前非事务阶段唯一预算，不得替换或刷新。
	// - reader：只在本次同步探针开放的原持锁会话读者，必须等待全部读取及defer。
	// 返回：完整且可用才Complete，确有安全执行证据才Executable；不确定为Indeterminate，错误不授予执行或记账权限。
	Inspect(ctx context.Context, reader MigrationEvidenceReader) (NonTransactionalState, error)
}

type NonTransactionalEvidenceConfig struct {
	Version   int64
	TimeoutMS uint64
	Probe     MigrationCompletionProbe
}

// freezeEvidence 业务作用：冻结非事务版本、独立正预算和探针绑定，避免宿主方法或候选修改改变执行权限。
// 参数说明：
// - scripts：已经冻结的脚本集合，仅NonTransactional版本可以绑定证据。
// - declarations：每版本最多一份，数量最多16384，预算大于零且不超过一年。
// 返回：独立有界证据目录；重复、未知版本、类型化空探针或预算非法拒绝，不调用探针或关闭其宿主资源。
func freezeEvidence(scripts []MigrationScriptSnapshot, declarations []NonTransactionalEvidenceConfig) (map[int64]NonTransactionalEvidenceConfig, error) {
	if len(declarations) > core.MaxMigrations {
		return nil, migrationError(core.Capacity)
	}
	allowed := make(map[int64]bool)
	for _, script := range scripts {
		if script.NonTransactional {
			allowed[script.Version] = true
		}
	}
	result := make(map[int64]NonTransactionalEvidenceConfig, len(declarations))
	for _, declaration := range declarations {
		if !allowed[declaration.Version] || nilProbe(declaration.Probe) {
			return nil, ErrInvalid
		}
		if _, exists := result[declaration.Version]; exists {
			return nil, ErrInvalid
		}
		if declaration.TimeoutMS == 0 || declaration.TimeoutMS > core.MaxMigrationLockTimeoutMS {
			failure, _ := core.NewMigrationError(core.MigrationErrorDetails{
				Kind:      core.InvalidLockTimeout,
				TimeoutMS: declaration.TimeoutMS,
			}, nil)
			return nil, failure
		}
		result[declaration.Version] = declaration
	}
	return result, nil
}

// nilProbe 业务作用：调用宿主探针前拒绝接口中的类型化空能力，不通过宿主格式化或反射方法推断身份。
// 参数说明：
// - probe：候选只读完成证据能力。
// 返回：空接口或动态可空值为nil时true，不调用其方法。
func nilProbe(probe MigrationCompletionProbe) bool {
	if probe == nil {
		return true
	}
	v := reflect.ValueOf(probe)
	switch v.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan, reflect.Interface:
		return v.IsNil()
	default:
		return false
	}
}

// inspectEvidence 业务作用：在本轮受限读者内同步取得宿主裁决，并在返回前撤销和排干全部真实读取。
// 参数说明：
// - ctx：阶段固定预算。
// - session：原持锁物理会话。
// - probe：已经冻结且非空的宿主只读探针。
// 返回：宿主状态及原失败；被忽略的读者拒绝同样阻断，panic或Goexit仍先等待真实读取关闭。
func inspectEvidence(ctx context.Context, session *natx.Session, probe MigrationCompletionProbe) (state NonTransactionalState, err error) {
	reader := newEvidenceReader(ctx, session)
	err = ErrEvidenceInterrupted
	defer func() {
		// 完成返回值不能掩盖读者首错或未等待的SQL，先封闭并实际排干再允许后续发布。
		if cause := reader.seal(); cause != nil && err == nil {
			err = cause
		}
	}()
	state, err = probe.Inspect(ctx, reader)
	return state, err
}

// evidenceFailure 业务作用：以必要版本及预算交付稳定非事务保护事实，不展开原SQL或宿主错误。
// 参数说明：
// - kind：缺少探针、完成证据不足或非事务期限耗尽的已知类别。
// - version：本轮真实迁移版本。
// - timeout：只有NonTransactionalTimeout携带已验证正毫秒。
// - cause：仅供宿主显式核对的原失败。
// 返回：独立有限事实，不授予续跑、补偿或提交权限。
func evidenceFailure(kind core.MigrationErrorKind, version int64, timeout uint64, cause error) error {
	failure, _ := core.NewMigrationError(core.MigrationErrorDetails{
		Kind:      kind,
		Version:   &version,
		TimeoutMS: timeout,
	}, cause)
	return failure
}

// applyNonTransactional 业务作用：在原会话锁内先核实现场，至多执行一次非事务SQL，并仅在完整证据成立后登记成功历史。
// 参数说明：
// - ctx：原会话及父执行取消，不获得新的全程预算。
// - session：原持锁物理会话。
// - database：原数据库身份。
// - key：稳定迁移锁域。
// - pid：原backend身份。
// - table：已审计且精确引用的原catalog。
// - script：明确NonTransactional的冻结原SQL。
// - report：历史确认时立即累计的外层下界，后续异常不倒扣。
// - cancelGate：阶段期限耗尽时撤销原会话全部新SQL的内部能力。
// 返回：完整证据、单行autocommit记账及原路径恢复确认时nil；不确定不执行，不重发SQL，超时后只关闭原会话兜底。
func (s *pgsqlGateState) applyNonTransactional(ctx context.Context, session *natx.Session, database string, key, pid int64, table string, script MigrationScriptSnapshot, report *core.MigrationReport, cancelGate context.CancelFunc) (err error) {
	declaration, exists := s.evidence[script.Version]
	if !exists {
		// 没有完整版本绑定的证据时不执行不可回滚动作，已有历史和锁不能代替完成条件。
		return evidenceFailure(core.NonTransactionalEvidenceRequired, script.Version, 0, nil)
	}
	stage := newPhaseBudget(ctx, time.Now(), declaration.TimeoutMS, cancelGate)
	defer stage.cancel()
	probeCtx, cancelProbe := context.WithDeadline(stage.ctx, stage.deadline)
	defer cancelProbe()
	defer func() {
		if stage.finish() {
			// 超时不发布成功或再排unlock，保留可能的外部副作用，由原Source实际退役会话。
			err = evidenceFailure(core.NonTransactionalTimeout, script.Version, declaration.TimeoutMS, err)
		}
	}()
	var originalPath, installed string
	if err := session.Scan("SELECT pg_catalog.current_setting('search_path')", nil, &originalPath); err != nil {
		return err
	}
	path := `"` + s.schema + `",pg_catalog,pg_temp`
	if err := session.Scan("SELECT pg_catalog.set_config('search_path',$1,false)", []any{path}, &installed); err != nil {
		return err
	}
	if err := checkAuthority(session.Scan, database, key, pid, s.schema); err != nil {
		return err
	}
	if !time.Now().Before(stage.deadline) {
		// 探针本身属于同一阶段，绝对时限之后不再启动新的宿主工作。
		return context.DeadlineExceeded
	}
	state, cause := inspectEvidence(probeCtx, session, declaration.Probe)
	if cause != nil {
		return backend(cause)
	}
	executed := false
	switch state {
	case EvidenceComplete:
	case EvidenceExecutable:
		// 只有现场明确允许安全执行才发送原SQL；证据不足不等于可以重复一次未知副作用。
		if err := checkAuthority(session.Scan, database, key, pid, s.schema); err != nil {
			return err
		}
		// timer调度可能迟到，发送不可回滚SQL前仍按原绝对时刻复验，不能只依赖尚未关闭的Done。
		if !time.Now().Before(stage.deadline) {
			return context.DeadlineExceeded
		}
		if _, err := session.Exec(script.SQL); err != nil {
			return err
		}
		executed = true
		state, cause = inspectEvidence(probeCtx, session, declaration.Probe)
		if cause != nil {
			return backend(cause)
		}
		if state != EvidenceComplete {
			return evidenceFailure(core.CompletionEvidenceMissing, script.Version, 0, nil)
		}
	case EvidenceIndeterminate:
		return evidenceFailure(core.CompletionEvidenceMissing, script.Version, 0, nil)
	default:
		return backend(ErrEvidenceState)
	}
	if err := checkAuthority(session.Scan, database, key, pid, s.schema); err != nil {
		return err
	}
	if !time.Now().Before(stage.deadline) {
		// 完整证据和仍持有的锁也不能越过本阶段时限发布成功历史。
		return context.DeadlineExceeded
	}
	// 完整目标证据必须先于历史发布；之前崩溃留下的完整状态可以只补记，不再次执行原SQL。
	result, cause := session.Exec("INSERT INTO "+table+"(version,description,success,checksum,execution_time) VALUES($1,$2,TRUE,$3,-1)", script.Version, script.Description, script.Checksum)
	if cause != nil {
		return cause
	}
	if cause := oneRow(result); cause != nil {
		return cause
	}
	report.Applied++
	if stage.finish() {
		return nil
	}
	// 正常阶段结束后才按原父预算恢复会话路径；已超时或失败的路径不追加补偿SQL而直接物理退役。
	if cause := session.Scan("SELECT pg_catalog.set_config('search_path',$1,false)", []any{originalPath}, &installed); cause != nil {
		return cause
	}
	gateLogger.InfoContext(ctx, "PostgreSQL nontransactional migration completion recorded", "operation", "completion_recorded", "sql_executed", executed, "confirmed_applied", report.Applied)
	return nil
}
