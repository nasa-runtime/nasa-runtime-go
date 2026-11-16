package job

import (
	"context"
	"strconv"
)

type DuePlanSlice struct {
	Plan   *DuePlan
	Offset uint32
	Count  uint32
}

// FireDuePlansBatch 业务作用：按显式片段顺序将同分片多个原任务计划合为一次逐项CAS提交，共享原子脚本的同一个Redis时刻。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的总预算，覆盖整批冻结、确认、提交、解析及最终日志。
// - slices：1至MaxDueBatchItems个原计划连续片段，总项数1至MaxDueBatchItems；原私有来源、完整运行参数与共同索引键必须一致，构造期间不得并发改写。
// 返回：按片段及片段内原序排列的完整回执，已知拒绝仍保留各项事实；绑定、片段或总预算不成立时无Redis调用。Unknown可能已部分发布，不自动拆批、重算或重发，不调用Handler或授予执行权。
func (p *RuntimeProfile) FireDuePlansBatch(ctx context.Context, slices []DuePlanSlice) (DueBatchResult, error) {
	if p == nil || p.state == nil {
		return DueBatchResult{}, ErrRuntimeProfile
	}
	if err := layoutCallContext(ctx); err != nil {
		return DueBatchResult{}, err
	}
	batch, err := p.state.duePlansBatchPlan(slices)
	if err != nil {
		return DueBatchResult{}, err
	}
	return p.state.submitDueBatch(ctx, batch)
}

// duePlansBatchPlan 业务作用：写入前整体核对所有片段及共同同槽索引，以封闭总预算保留跨任务的原序解释条件。
// 参数说明：
// - slices：显式原计划与片段范围，不由可变公开描述重建计划或路由。
// 返回：最多256项的独立键参数与解释条件；空片段、越界、跨来源、配置差异或不同分片整体拒绝，不交付部分批次。
func (s *runtimeProfileState) duePlansBatchPlan(slices []DuePlanSlice) (dueBatchPlan, error) {
	if len(slices) == 0 || len(slices) > MaxDueBatchItems {
		return dueBatchPlan{}, ErrDueBatchInput
	}
	selection := append([]DuePlanSlice(nil), slices...)
	var total uint64
	for _, part := range selection {
		total += uint64(part.Count)
		if part.Count == 0 || total > MaxDueBatchItems {
			return dueBatchPlan{}, ErrDueBatchInput
		}
	}
	batch := dueBatchPlan{
		keys:  make([]string, 0, 3+int(total)*3),
		args:  []any{strconv.FormatUint(total, 10)},
		items: make([]dueFirePlan, 0, total),
	}
	for _, part := range selection {
		frozen, err := s.dueBatchPlan(part.Plan, part.Offset, part.Count)
		if err != nil {
			return dueBatchPlan{}, ErrDueBatchInput
		}
		if len(batch.keys) == 0 {
			batch.keys = append(batch.keys, frozen.keys[:3]...)
		} else {
			// 三个共同索引同时一致才能共享原批量脚本；不能把另一个分片的任务写入当前slot。
			for index := 0; index < 3; index++ {
				if batch.keys[index] != frozen.keys[index] {
					return dueBatchPlan{}, ErrDueBatchInput
				}
			}
		}
		batch.keys = append(batch.keys, frozen.keys[3:]...)
		batch.args = append(batch.args, frozen.args[1:]...)
		batch.items = append(batch.items, frozen.items...)
	}
	return batch, nil
}
