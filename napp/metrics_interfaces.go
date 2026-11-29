package napp

import (
	"context"
	"errors"
	"sync/atomic"

	"nasa/hystrix"
	metrics "nasa/nametrics-core"
)

type applicationInterfaceMetrics struct {
	directory *directory
	reserved  *hystrix.MetricsSource
	runtime   atomic.Pointer[hystrix.MetricsSource]
}

// prepareInterfaceMetrics 业务作用：在应用资源准备期按同代 Hystrix 配置预留完整接口指标目录。
// 参数说明：
// - ctx：本次配置与资源登记预算。
// - scope：仅可登记本应用独立的只读接口观测入口。
// 返回：启用的配置交付原目录；停用不登记，超额或声明错误时拒绝启动。
func (o *metricsExporterOwner) prepareInterfaceMetrics(ctx context.Context, scope *Scope) error {
	plan, err := o.options.Config.HystrixPlan(ctx)
	if err != nil || !plan.enabled {
		return err
	}
	source, err := hystrix.NewMetricsSource(plan.options.MaxCommands)
	if err != nil {
		return err
	}
	reader := &applicationInterfaceMetrics{
		directory: scope.directory,
		reserved:  source,
	}
	if err := Provide[metrics.Reader](scope, MetricsInterfacesResource, reader); err != nil {
		return err
	}
	o.interfaces = reader
	return nil
}

// bindRuntime 业务作用：在初始化屏障后把目录接到本应用同一原生受管命令表，拒绝借用进程内的其它应用。
// 参数说明: 无。
// 返回：完成原目录绑定时成功。没有命令所有者时目录保持空，错型或超额时阻止接流。
func (r *applicationInterfaceMetrics) bindRuntime() error {
	handle, err := lookupRegisteredInitializerHandle[*applicationHystrix](r.directory, HystrixInitializer, hystrixRuntimeResource)
	if errors.Is(err, ErrResourceMissing) {
		return nil
	}
	if err != nil {
		return err
	}
	// type 与目录证明本作用域拥有实际命令代次。只有完整校验后的读者才准发送该代事实。
	if handle.value == nil || handle.value.app != r.directory.application {
		return ErrResourceInvalid
	}
	bound, err := r.reserved.ForRuntime(handle.value.runtime)
	if err != nil {
		return err
	}
	if !r.runtime.CompareAndSwap(nil, bound) {
		return ErrResourceInvalid
	}
	return nil
}

// Catalog 业务作用：让应用元数据组在命令安装前即可审计完整展开预算。
// 参数说明: 无。
// 返回：生命周期固定的原目录，挂接实际代次时不改变其身份。
func (r *applicationInterfaceMetrics) Catalog() (*metrics.Catalog, error) {
	return r.reserved.Catalog()
}

// Snapshot 业务作用：只读取本应用绑定的命令代次，并在尚无 owner 时保留空的原目录快照。
// 参数说明：
// - ctx：本次读取与输出审计的取消和期限。
// - limits：整批标签值预算。
// 返回：符合原有界目录的累计样本；目录未挂接时交付空样本，不查找其它运行时。
func (r *applicationInterfaceMetrics) Snapshot(ctx context.Context, limits metrics.SnapshotLimits) (*metrics.Snapshot, error) {
	if runtime := r.runtime.Load(); runtime != nil {
		return runtime.Snapshot(ctx, limits)
	}
	catalog, err := r.reserved.Catalog()
	if err != nil {
		return nil, err
	}
	return catalog.FreezeSnapshot(ctx, nil, limits)
}
