package nafka

import (
	"context"
	"errors"
	"math"
	"slices"
)

var (
	ErrCheckpointBusy           = errors.New("Kafka replay checkpoint already has an owner")
	ErrCheckpointClosed         = errors.New("Kafka replay checkpoint lease is closed")
	ErrCheckpointContract       = errors.New("Kafka replay checkpoint contract does not match")
	ErrCheckpointFenced         = errors.New("Kafka replay checkpoint lease lost its authority")
	ErrCheckpointStaleRevision  = errors.New("Kafka replay checkpoint revision is stale")
	ErrCheckpointIO             = errors.New("Kafka replay checkpoint storage operation failed")
	ErrCheckpointOutcomeUnknown = errors.New("Kafka replay checkpoint storage outcome is unknown")
)

// CheckpointStore 提供先取得持久独占权再交付回放推进能力的存储。
type CheckpointStore interface {
	// Load 业务作用：只读查看一个任务的持久进度。
	// 参数说明：
	// - ctx：本次加载进入存储前的上下文。
	// - taskID：稳定回放任务名称。
	// 返回：完整独立快照，任务不存在时返回 nil。
	Load(ctx context.Context, taskID string) (*ReplayCheckpoint, error)

	// Claim 业务作用：独占任务并持久化新的所有权代次。
	// 参数说明：
	// - ctx：进入存储前的调用范围。
	// - initial：原计划尚未推进的冻结声明。
	// 返回：新代次持久化之后才交付独占 lease。
	Claim(ctx context.Context, initial ReplayCheckpoint) (CheckpointLease, error)
}

// CheckpointLease 管理当前持久所有权和可确认的连续进度。
type CheckpointLease interface {
	// Checkpoint 业务作用：查看本 lease 最后确认持久化的快照。
	// 参数说明: 无。
	// 返回：独立的已确认进度。
	Checkpoint() ReplayCheckpoint

	// Verify 业务作用：在新的业务副作用前复验当前所有权和持久证据。
	// 参数说明：
	// - ctx：进入存储前的调用范围。
	// 返回：独占权与最后确认进度仍一致时成功。
	Verify(ctx context.Context) error

	// Advance 业务作用：目标成功后按原冻结范围条件推进所有分区的单调进度。
	// 参数说明：
	// - ctx：进入存储前的调用范围。
	// - expectedRevision：调用方已观察到的持久序号。
	// - positions：按原范围声明的完整新进度。
	// 返回：实际持久化后的独立快照或缺少推进权的错误。
	Advance(ctx context.Context, expectedRevision uint64, positions []ReplayPosition) (ReplayCheckpoint, error)

	// Close 业务作用：撤销当前 lease 并归还实际持久所有权。
	// 参数说明: 无。
	// 返回：资源真实释放后成功。重复调用不会影响后续所有者。
	Close() error
}

// checkpointContext 业务作用：拒绝在调用已撤销后开始新的存储责任。
// 参数说明：
// - ctx：本次调用提供的上下文。
// 返回：调用仍有效时成功。
func checkpointContext(ctx context.Context) error {
	if ctx == nil {
		return ErrCheckpointConfig
	}
	return ctx.Err()
}

// validateCheckpointClaim 业务作用：只允许原冻结初始声明接管任务，历史快照不能自授新代次。
// 参数说明：
// - initial：调用者提交的初始冻结进度。
// 返回：合法初始身份、零代次和零序号且未推进时成功。
func validateCheckpointClaim(initial ReplayCheckpoint) error {
	if initial.Validate() != nil || initial.Generation != 0 || initial.Revision != 0 {
		return ErrCheckpointConfig
	}
	for _, position := range initial.Positions {
		if position.NextOffset != position.StartOffset {
			return ErrCheckpointConfig
		}
	}
	return nil
}

// claimedCheckpoint 业务作用：生成独占权接管后必须落盘的新代次。
// 参数说明：
// - initial：已校验的原冻结声明。
// - previous：持久存储中现有的同任务进度，首次不存在。
// 返回：保持原合同和已确认进度的新代次。合同变化或者序号用尽时拒绝。
func claimedCheckpoint(initial ReplayCheckpoint, previous *ReplayCheckpoint) (ReplayCheckpoint, error) {
	if previous == nil {
		initial.Generation = 1
		initial.Positions = slices.Clone(initial.Positions)
		return initial, nil
	}
	if !initial.SameContract(*previous) {
		return ReplayCheckpoint{}, ErrCheckpointContract
	}
	if previous.Generation == math.MaxInt64 || previous.Revision == math.MaxInt64 {
		return ReplayCheckpoint{}, ErrCheckpointCapacity
	}
	next := *previous
	next.Generation++
	next.Revision++
	return next, nil
}

// advanceCheckpoint 业务作用：在开始写入前验证序号及全部分区的单调确认。
// 参数说明：
// - current：当前 lease 最后确认的持久事实。
// - expectedRevision：调用方已观察的条件序号。
// - positions：原冻结范围内的新进度。
// 返回：通过合同复验且可以持久化的下一序号，旧序号或范围改变时拒绝。
func advanceCheckpoint(current ReplayCheckpoint, expectedRevision uint64, positions []ReplayPosition) (ReplayCheckpoint, error) {
	if current.Revision != expectedRevision {
		return ReplayCheckpoint{}, ErrCheckpointStaleRevision
	}
	if current.Revision == math.MaxInt64 {
		return ReplayCheckpoint{}, ErrCheckpointCapacity
	}
	next, err := NewReplayCheckpoint(current.TaskID, current.ContractFingerprint, current.Generation, current.Revision+1, positions)
	if err != nil {
		return ReplayCheckpoint{}, err
	}
	if !current.SameContract(next) {
		return ReplayCheckpoint{}, ErrCheckpointContract
	}
	for i, position := range next.Positions {
		// 回放只能确认原位置之后的安全前缀，防止旧调用重置已确认输入。
		if position.NextOffset < current.Positions[i].NextOffset {
			return ReplayCheckpoint{}, ErrCheckpointConfig
		}
	}
	return next, nil
}
