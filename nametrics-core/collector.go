package nametrics_core

import (
	"context"
	"errors"
	"slices"
)

const MaxCollectorConcurrent = 64

var ErrCollectorBusy = errors.New("nametrics-core: collector is busy")

type Reader interface {
	// Catalog 业务作用：交付本读者的固定元数据身份，供启动期审计，不在此入口执行业务采集。
	// 参数说明: 无。
	// 返回：稳定原目录的独立句柄；无效或不可用时返回错误，不取得来源关闭权限。
	Catalog() (*Catalog, error)
	// Snapshot 业务作用：同步读取本读者的事实并冻结为原目录快照，保留实际读取和defer责任。
	// 参数说明：
	// - ctx：本次读取预算，读者自行约束其I/O，取消不代表已进入的读取实际完成。
	// - limits：完整快照的标签值预算，不允许截断。
	// 返回：属于Catalog原身份的独立快照或错误，不能返回同名新目录或未完成的部分事实。
	Snapshot(ctx context.Context, limits SnapshotLimits) (*Snapshot, error)
}

type CollectorConfig struct {
	Readers       []Reader
	GroupLimits   GroupLimits
	MaxConcurrent int
}

type Collector struct {
	state *collectorState
}

type CollectorStats struct {
	Readers       int
	MaxConcurrent int
	InFlight      int
}

type collectorState struct {
	readers []Reader
	group   *Group
	slots   chan struct{}
}

// DefaultCollectorConfig 业务作用：为显式同步采集设置有限来源、全局指标预算和实际调用并发上限。
// 参数说明: 无。
// 返回：默认单个进行中采集和默认目录组预算；没有读者时可交付空快照，不启动后台循环。
func DefaultCollectorConfig() CollectorConfig {
	return CollectorConfig{
		GroupLimits:   DefaultGroupLimits(),
		MaxConcurrent: 1,
	}
}

// NewCollector 业务作用：冻结借用读者列表和原目录身份，完整审计后再交付有界同步采集入口。
// 参数说明：
// - config：固定读者、目录组预算和1至64个实际进行中采集；读者须支持配置的并发度。
// 返回：显式采集器；无效、冲突或不足预算整体拒绝，原元数据错误原样返回，不调用数据读取、不关闭读者或创建任务。
func NewCollector(config CollectorConfig) (*Collector, error) {
	if config.MaxConcurrent < 1 || config.MaxConcurrent > MaxCollectorConcurrent {
		return nil, ErrInvalid
	}
	if _, err := NewGroup(nil, config.GroupLimits); err != nil {
		return nil, err
	}
	if len(config.Readers) > config.GroupLimits.MaxCatalogs {
		return nil, ErrCapacity
	}
	readers := slices.Clone(config.Readers)
	catalogs := make([]*Catalog, 0, len(readers))
	for _, reader := range readers {
		if reader == nil {
			return nil, ErrInvalid
		}
		catalog, err := reader.Catalog()
		if err != nil {
			return nil, err
		}
		if catalog == nil || catalog.state == nil {
			return nil, ErrInvalid
		}
		for _, family := range catalog.state.families {
			if family.domain == nil && family.reservedBytes == 0 {
				// 周期采集必须限制跨次组合，只有固定枚举或独占的生命周期预留能约束总值域。
				return nil, ErrInvalid
			}
		}
		// 下一读者的元数据方法属于宿主代码，先捕获本次原身份，避免后续重赋其公开句柄改变登记集合。
		original := *catalog
		catalogs = append(catalogs, &original)
	}
	group, err := NewGroup(catalogs, config.GroupLimits)
	if err != nil {
		return nil, err
	}
	return &Collector{state: &collectorState{
		readers: readers,
		group:   group,
		slots:   make(chan struct{}, config.MaxConcurrent),
	}}, nil
}

// Catalog 业务作用：交付采集器合并目录的独立句柄，供宿主检查或组合更高层的固定采集合同。
// 参数说明: 无。
// 返回：原合并目录；零值采集器返回ErrInvalid，不触发读者调用。
func (c *Collector) Catalog() (*Catalog, error) {
	if c == nil || c.state == nil {
		return nil, ErrInvalid
	}
	return c.state.group.Catalog()
}

// Snapshot 业务作用：在实际并发槽内顺序读取全部原读者，核验每个来源身份并原子交付合并快照。
// 参数说明：
// - ctx：传给每个读者及合并审计的原预算，取消不提前释放尚在读取或defer中的责任。
// - limits：合并后全体标签值的预算，同时传给各读者作为本次读取上限。
// 返回：完整快照；忙时返回ErrCollectorBusy，错误原样返回且不调用其格式化或分类方法，panic与Goexit保留原栈，均不交付部分来源。
func (c *Collector) Snapshot(ctx context.Context, limits SnapshotLimits) (*Snapshot, error) {
	if ctx == nil || c == nil || c.state == nil || limits.MaxLabelBytes < 1 || limits.MaxLabelBytes > MaxSnapshotLabelBytes {
		return nil, ErrInvalid
	}
	state := c.state
	select {
	case state.slots <- struct{}{}:
	default:
		return nil, ErrCollectorBusy
	}
	// 槽覆盖ctx检查、读者真实正文/defer和合并审计；超时只表达预算，不能提前开放下一份实际工作。
	defer func() {
		<-state.slots
	}()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	snapshots := make([]*Snapshot, len(state.readers))
	for i, reader := range state.readers {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		snapshot, err := reader.Snapshot(ctx, limits)
		if err != nil {
			return nil, err
		}
		if snapshot == nil || snapshot.state == nil || snapshot.state.catalog != state.group.state.order[i] {
			// 每个读者只能交付自己登记的原目录，不能借其它读者或同名新目录替换本次事实。
			return nil, ErrInvalid
		}
		// 后续读者可以执行宿主代码，立即保留已经收到的只读状态，避免它重赋前一公开句柄。
		snapshots[i] = &Snapshot{state: snapshot.state}
	}
	return state.group.Merge(ctx, snapshots, limits)
}

// Stats 业务作用：观察固定来源数、配置并发度和仍保留实际采集责任的调用数。
// 参数说明: 无。
// 返回：进行中数量包含实际读者及其defer和合并审计；零值采集器返回ErrInvalid，不把取消当作退出。
func (c *Collector) Stats() (CollectorStats, error) {
	if c == nil || c.state == nil {
		return CollectorStats{}, ErrInvalid
	}
	state := c.state
	return CollectorStats{
		Readers:       len(state.readers),
		MaxConcurrent: cap(state.slots),
		InFlight:      len(state.slots),
	}, nil
}

// String 业务作用：采集器默认诊断不展开读者、目录或业务标签。
// 参数说明: 无。
// 返回：固定类型摘要。
func (c Collector) String() string {
	return "nametrics_core.Collector"
}

// GoString 业务作用：详细格式化同样保留借用读者和固定身份私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (c Collector) GoString() string {
	return c.String()
}
