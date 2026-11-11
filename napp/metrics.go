package napp

import (
	"context"

	metrics "nasa/nametrics-core"
)

const MetricsResource = "metrics"

// MetricsBinding只保存原应用句柄和固定目录资格，不向消费者交付可脱离借用作用域的来源。
type MetricsBinding struct {
	state *metricsBindingState
}

type metricsBindingState struct {
	handle Handle[metrics.Reader]
	group  *metrics.Group
}

type metricsBindingFailure struct {
	cause error
}

type metricsBorrowContext struct {
	context.Context
}

// BindMetricsReader 业务作用：将固定域指标读者绑定到原应用的借用、退役与真实排干责任。
// 参数说明：
// - ctx：当前准备预算，不得为空。
// - handle：经显式依赖查找的精确Reader句柄，不包含来源关闭权。
// - limits：完整来源目录、序列和每族标签域的独立预算。
// 返回：实现Reader的固定绑定；只读取一次元数据，非法目录或超限整体拒绝，不采集数据或接管来源。
func BindMetricsReader(ctx context.Context, handle Handle[metrics.Reader], limits metrics.GroupLimits) (*MetricsBinding, error) {
	if ctx == nil {
		return nil, ErrResourceUseInvalid
	}
	if _, err := metrics.NewGroup(nil, limits); err != nil {
		return nil, err
	}
	var group *metrics.Group
	err := handle.Use(metricsBorrowContext{Context: ctx}, func(reader metrics.Reader) error {
		catalog, err := reader.Catalog()
		if err != nil {
			return shieldMetricsFailure(err)
		}
		if catalog == nil {
			return metrics.ErrInvalid
		}
		// 先固定原目录句柄，后续宿主context或读者不能把资格切换为同名新目录。
		original := *catalog
		if err := ctx.Err(); err != nil {
			// 准备预算结束后不交付新的绑定资格，实际元数据调用已经退出才能归还借用。
			return shieldMetricsFailure(err)
		}
		descriptors, err := original.Descriptors()
		if err != nil {
			return err
		}
		for _, descriptor := range descriptors {
			family, err := original.Lookup(descriptor.Name)
			if err != nil {
				return err
			}
			domain, err := family.LabelDomain()
			if err != nil {
				return err
			}
			if domain == nil {
				// 受管出口必须在准备期确定全部合法标签，不能在后续采集中逐批替换身份域。
				return metrics.ErrInvalid
			}
		}
		group, err = metrics.NewGroup([]*metrics.Catalog{&original}, limits)
		if err != nil {
			return err
		}
		return shieldMetricsFailure(ctx.Err())
	})
	if err != nil {
		return nil, restoreMetricsFailure(err)
	}
	return &MetricsBinding{state: &metricsBindingState{
		handle: handle,
		group:  group,
	}}, nil
}

// Catalog 业务作用：交付准备时已经审计的指标合同，不重新进入来源元数据或赋予新借用资格。
// 参数说明: 无。
// 返回：独立目标目录句柄；退役后仍可读取合同，零值绑定返回ErrInvalid。
func (b *MetricsBinding) Catalog() (*metrics.Catalog, error) {
	if b == nil || b.state == nil {
		return nil, metrics.ErrInvalid
	}
	return b.state.group.Catalog()
}

// Snapshot 业务作用：在原应用真实资源借用内读取并核验原来源快照，阻止退役后新采集或同名目录替代。
// 参数说明：
// - ctx：来源读取和整批审计的原预算，取消不代表实际读取及defer已经退出。
// - limits：完整快照的累计标签字节预算。
// 返回：属于固定目标目录的独立快照或原错误；借用覆盖读取、defer、合并和资源终态日志，不关闭来源。
func (b *MetricsBinding) Snapshot(ctx context.Context, limits metrics.SnapshotLimits) (*metrics.Snapshot, error) {
	if b == nil || b.state == nil || limits.MaxLabelBytes < 1 || limits.MaxLabelBytes > metrics.MaxSnapshotLabelBytes {
		return nil, metrics.ErrInvalid
	}
	if ctx == nil {
		return nil, ErrResourceUseInvalid
	}
	state := b.state
	var snapshot *metrics.Snapshot
	err := state.handle.Use(metricsBorrowContext{Context: ctx}, func(reader metrics.Reader) error {
		original, err := reader.Snapshot(ctx, limits)
		if err != nil {
			// 资源日志只接触固定错误外壳，不能调用来源错误的Is或Unwrap等任意宿主代码。
			return shieldMetricsFailure(err)
		}
		snapshot, err = state.group.Merge(ctx, []*metrics.Snapshot{original}, limits)
		return shieldMetricsFailure(err)
	})
	if err != nil {
		return nil, restoreMetricsFailure(err)
	}
	return snapshot, nil
}

// Identity 业务作用：让宿主关联原应用和资源日志，不授予按名称重新寻找来源的能力。
// 参数说明: 无。
// 返回：准备时绑定的进程内资源身份；零值绑定返回空身份，退役不会换代。
func (b *MetricsBinding) Identity() ResourceIdentity {
	if b == nil || b.state == nil {
		return ResourceIdentity{}
	}
	return b.state.handle.Identity()
}

// Err 业务作用：在资源入口检查取消时保留原错误，同时隔离资源分类对任意宿主错误方法的调用。
// 参数说明: 无。
// 返回：标准取消原值或不展开来源的固定外壳；实际Reader仍收到调用方原context。
func (c metricsBorrowContext) Err() error {
	return shieldMetricsFailure(c.Context.Err())
}

// shieldMetricsFailure 业务作用：把未知错误与资源层分类隔离，避免观察行为增加任意执行责任。
// 参数说明：
// - err：来源或context原错误，允许为空。
// 返回：空值和标准取消保持原值，其余用不含Unwrap的固定外壳保留原引用。
func shieldMetricsFailure(err error) error {
	if err == nil || err == context.Canceled || err == context.DeadlineExceeded {
		return err
	}
	return metricsBindingFailure{cause: err}
}

// restoreMetricsFailure 业务作用：资源真实借用和结果日志退出后，将原错误归还业务调用者。
// 参数说明：
// - err：资源入口或正文的裁决。
// 返回：仅移除本适配器的固定外壳，不执行错误方法或递归解包其它错误。
func restoreMetricsFailure(err error) error {
	if failure, ok := err.(metricsBindingFailure); ok {
		return failure.cause
	}
	return err
}

// Error 业务作用：资源结果诊断不展开指标来源的任意错误内容。
// 参数说明: 无。
// 返回：不含来源、标签或凭据的固定错误文本。
func (f metricsBindingFailure) Error() string {
	return "napp: metrics resource operation failed"
}

// String 业务作用：默认格式化不展开资源、读者或指标标签。
// 参数说明: 无。
// 返回：固定类型摘要。
func (b MetricsBinding) String() string {
	return "napp.MetricsBinding"
}

// GoString 业务作用：详细格式化同样保留原应用句柄的私有边界。
// 参数说明: 无。
// 返回：固定类型摘要。
func (b MetricsBinding) GoString() string {
	return b.String()
}
