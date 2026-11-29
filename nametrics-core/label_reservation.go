package nametrics_core

import (
	"context"
	"sync"
)

type catalogLabelReservations struct {
	mu       sync.Mutex
	families map[int]*labelReservationState
}

type labelReservationState struct {
	keys  map[string]struct{}
	bytes int
}

type labelReservation struct {
	key   sampleKey
	bytes int
}

type labelReservationGrowth struct {
	sets  uint64
	bytes int
}

// reserveLabels 业务作用：在原目录内原子登记一份有效快照发现的新组合，旧身份在采集缺席后仍保留容量。
// 参数说明：
// - ctx：接纳预算；取消通道在进入目录锁前固定。
// - candidates：已完成类型、值大小和单批唯一性校验的候选组合及原值字节成本。
// 返回：全部新组合已登记或全部拒绝，失败不消耗预留和现有组合，也不修改固定枚举域。
func (c *catalogState) reserveLabels(ctx context.Context, candidates []labelReservation) error {
	done := ctx.Done()
	reservations := c.reserved
	reservations.mu.Lock()
	select {
	case <-done:
		reservations.mu.Unlock()
		return ctx.Err()
	default:
	}
	growth := make(map[int]labelReservationGrowth)
	for _, candidate := range candidates {
		index := candidate.key.family
		state := reservations.families[index]
		var usedSets uint64
		var usedBytes int
		if state != nil {
			if _, present := state.keys[candidate.key.labels]; present {
				continue
			}
			usedSets, usedBytes = uint64(len(state.keys)), state.bytes
		}
		family, change := c.families[index], growth[index]
		if change.sets >= family.labelSets-usedSets || candidate.bytes > family.reservedBytes-usedBytes-change.bytes {
			reservations.mu.Unlock()
			return ErrCapacity
		}
		change.sets++
		change.bytes += candidate.bytes
		growth[index] = change
	}
	select {
	case <-done:
		reservations.mu.Unlock()
		return ctx.Err()
	default:
	}
	// 全族都能容纳实际新增组合后才发布任何成员，跨族超额或并发争用不会留下部分占用。
	for index, change := range growth {
		state := reservations.families[index]
		if state == nil {
			state = &labelReservationState{keys: make(map[string]struct{}, int(change.sets))}
			reservations.families[index] = state
		}
		state.bytes += change.bytes
	}
	for _, candidate := range candidates {
		if _, changed := growth[candidate.key.family]; changed {
			reservations.families[candidate.key.family].keys[candidate.key.labels] = struct{}{}
		}
	}
	reservations.mu.Unlock()
	return nil
}
