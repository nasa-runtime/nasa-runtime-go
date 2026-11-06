package napp

import (
	"context"
	"errors"
	"log/slog"
	"math"

	"nasa/naml"
)

var ErrConfigObservationStale = errors.New("napp: configuration observation has advanced")
var ErrConfigObservationExhausted = errors.New("napp: configuration observation sequence exhausted")

// ConfigObservation 描述已接受的完整来源事实，不包含路径、值或摘要，也不是业务配置及组件应用版本。
type ConfigObservation struct {
	OwnerID uint64
	// Revision 从完整初始候选的1开始，仅在接受不同来源身份时递增。
	Revision uint64
	Resolve  naml.Report
	Watch    naml.WatchPlanReport
}

// configObservation 业务作用：从完整候选提取有限规模，避免观察状态持有配置正文或借入根。
// 参数说明：
// - owner：冻结来源实例身份。
// - revision：已经裁决的来源观察序号。
// - candidate：完成求值和来源复验的不可变候选。
// 返回：不含原始材料的独立报告。
func configObservation(owner, revision uint64, candidate *naml.FileConfig) ConfigObservation {
	return ConfigObservation{
		OwnerID:  owner,
		Revision: revision,
		Resolve:  candidate.Resolution().Report(),
		Watch:    candidate.WatchPlan().Report(),
	}
}

// Observation 业务作用：读取最近已接受的来源观察，供宿主发起带期望序号的候选受理。
// 参数说明: 无。
// 返回：独立安全报告；nil 或未初始化来源为零值，不检查当前文件系统或业务健康。
func (s *FileConfigSource) Observation() ConfigObservation {
	if s == nil {
		return ConfigObservation{}
	}
	s.observationMu.Lock()
	defer s.observationMu.Unlock()
	return s.observation
}

// AcceptObservation 业务作用：完整复验候选后按期望序号接受来源事实，阻止迟到受理覆盖较新的观察。
// 参数说明：
// - ctx：实际来源复验及进入同步提交前的取消和期限。
// - candidate：本来源实例交付的完整候选，不代表已应用资源。
// - expected：宿主开始本轮处理时读取的 Observation.Revision，必须在读取前后均仍为当前序号。
// 返回：成功的独立报告及来源身份是否变化；失败返回零报告和 false，保留旧观察。开始同步提交后取消不回滚记录。
func (s *FileConfigSource) AcceptObservation(ctx context.Context, candidate *FileConfigCandidate, expected uint64) (result ConfigObservation, changed bool, err error) {
	if s == nil {
		observeInvalidConfigSource()
		return ConfigObservation{}, false, ErrConfigSourceInvalid
	}
	defer func() {
		s.observeConfigObservation(result, changed, err)
	}()
	if ctx == nil || s.loader == nil || s.authority == nil || candidate == nil || candidate.source != s || candidate.config == nil {
		return ConfigObservation{}, false, ErrConfigSourceInvalid
	}
	if err := ctx.Err(); err != nil {
		return ConfigObservation{}, false, err
	}
	// 已知过期的轮次不再读取来源；真正的发布资格还须在读取结束后重新比较。
	if expected == 0 || s.Observation().Revision != expected {
		return ConfigObservation{}, false, ErrConfigObservationStale
	}
	if err := s.Revalidate(ctx, candidate); err != nil {
		return ConfigObservation{}, false, err
	}
	if err := ctx.Err(); err != nil {
		return ConfigObservation{}, false, err
	}
	digest := candidate.config.SourceFingerprint().Digest()
	// 取消检查通过后进入同步提交；控制锁内只有身份裁决和有限状态赋值，不做来源或日志 I/O。
	s.observationMu.Lock()
	defer s.observationMu.Unlock()
	if s.observation.Revision != expected {
		return ConfigObservation{}, false, ErrConfigObservationStale
	}
	changed = digest != s.observedDigest
	if changed && expected == math.MaxUint64 {
		// 序号不能回绕或用饱和值接受不同身份，否则旧期望值会重新获得覆盖资格。
		return ConfigObservation{}, false, ErrConfigObservationExhausted
	}
	revision := expected
	if changed {
		revision++
	}
	result = configObservation(s.id, revision, candidate.config)
	s.observedDigest = digest
	s.observation = result
	return result, changed, nil
}

// observeConfigObservation 业务作用：在状态裁决完成且控制锁释放后记录观察接受、拒绝及固定门禁恢复。
// 参数说明：
// - result：成功提交的安全报告；零序号表示本轮未接受。
// - changed：本轮是否推进来源身份，不代表业务值或资源变化。
// - err：正常返回的错误；无结果且无错误表示异常退出。
// 返回：无返回值；日志不持观察锁，提交完成后日志阻塞不会撤销已经接受的事实。
func (s *FileConfigSource) observeConfigObservation(result ConfigObservation, changed bool, err error) {
	if result.Revision == 0 {
		index, reason, level := configSourceReason(err)
		switch {
		case errors.Is(err, ErrConfigObservationStale):
			index, reason, level = 8, "stale_observation", slog.LevelWarn
		case errors.Is(err, ErrConfigObservationExhausted):
			index, reason, level = 9, "sequence_exhausted", slog.LevelWarn
		}
		if decision := s.observationFaults[index].Failure(); decision.Emit {
			applicationLogger.Log(context.Background(), level, "configuration observation rejected", "operation", "config_observation_reject", "owner_id", s.id, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range s.observationFaults {
		if decision := s.observationFaults[index].Recovery(); decision.Emit {
			applicationLogger.Info("configuration observation accepted after rejection", "operation", "config_observation_recovered", "owner_id", s.id, "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	applicationLogger.Info("configuration observation accepted", "operation", "config_observation_accepted", "owner_id", s.id, "observation_revision", result.Revision, "changed", changed, "file_slots", result.Watch.FileSlots)
}
