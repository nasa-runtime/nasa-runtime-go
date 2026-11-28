package napp

import (
	"context"
	"errors"

	"nasa/naobject"
)

// ObjectStore 业务作用：为已开放应用按确切名称交付受管对象存储。
// 参数说明：
// - name：原启动配置启用的对象存储名称。
// 返回：绑定原应用和原资源的业务接口；未知名称、关闭及启动前拒绝，不回退到其它来源。
func (a *Application) ObjectStore(name string) (naobject.ObjectStore, error) {
	if !validNamedStoreName(name) {
		return nil, ErrResourceInvalid
	}
	handle, err := lookupReadyInitializerHandle[applicationObjectStore](a, ObjectStoresInitializer, name)
	if err != nil {
		return nil, err
	}
	return &managedObjectStore{
		gate:   a.gate,
		handle: handle,
	}, nil
}

// LookupObjectStore 业务作用：为原 Service 或 Batch 的下游初始化器绑定精确对象存储。
// 参数说明：
// - scope：当前阶段权限，须显式声明 ObjectStoresInitializer 依赖。
// - name：原启用资源名称。
// 返回：只带业务方法的同代句柄；离开准备阶段、未声明依赖或缺名时拒绝。
func LookupObjectStore(scope *Scope, name string) (naobject.ObjectStore, error) {
	if !validNamedStoreName(name) {
		return nil, ErrResourceInvalid
	}
	handle, err := LookupInitializerResource[applicationObjectStore](scope, ObjectStoresInitializer, name)
	if err != nil {
		return nil, err
	}
	return &managedObjectStore{
		gate:   scope.gate,
		handle: handle,
	}, nil
}

// Put 业务作用：在同一应用对象存储内完成原上传及真实依赖观察。
// 参数说明：
// - ctx：上传原取消及期限。
// - input：完整正文、对象身份及条件创建，完成前不得并发修改正文。
// 返回：原对象元数据或领域错误，远端写入失败可能仍已生效。
func (m *managedObjectStore) Put(ctx context.Context, input naobject.PutObject) (naobject.ObjectMetadata, error) {
	return useManagedObjectStore(m, ctx, func(store *naobject.S3ObjectStore) (naobject.ObjectMetadata, error) {
		return store.Put(ctx, input)
	})
}

// Get 业务作用：在原应用实际物理读取期间保持当前对象池，并在传输后更新原来源证据。
// 参数说明：
// - ctx：完整下载原期限。
// - key：确切的相对对象身份。
// 返回：经过容量和一致性校验的完整对象或原错误；关闭后拒绝新请求。
func (m *managedObjectStore) Get(ctx context.Context, key naobject.ObjectKey) (naobject.GetObject, error) {
	return useManagedObjectStore(m, ctx, func(store *naobject.S3ObjectStore) (naobject.GetObject, error) {
		return store.Get(ctx, key)
	})
}

// Head 业务作用：按当前应用原资源取得对象元数据，不读取正文或创建其它连接。
// 参数说明：
// - ctx：原查询预算。
// - key：确切对象身份。
// 返回：原持久元数据或领域错误，依赖证据使用实际远端结果更新。
func (m *managedObjectStore) Head(ctx context.Context, key naobject.ObjectKey) (naobject.ObjectMetadata, error) {
	return useManagedObjectStore(m, ctx, func(store *naobject.S3ObjectStore) (naobject.ObjectMetadata, error) {
		return store.Head(ctx, key)
	})
}

// Delete 业务作用：在应用实际借用中幂等删除原对象并保留确定结局。
// 参数说明：
// - ctx：原删除期限。
// - key：确切对象身份。
// 返回：来自原存储的成功、删除未知或关闭拒绝，不自动重发。
func (m *managedObjectStore) Delete(ctx context.Context, key naobject.ObjectKey) error {
	_, err := useManagedObjectStore(m, ctx, func(store *naobject.S3ObjectStore) (struct{}, error) {
		return struct{}{}, store.Delete(ctx, key)
	})
	return err
}

// useManagedObjectStore 业务作用：在接纳前获取原可排干的借用，持续保有源直到实际网络和健康观察结束。
// 参数说明：
// - managed：业务持有的原应用对象句柄。
// - ctx：本次对象调用原预算。
// - action：一次同步领域请求。
// 返回：原调用结果。应用或资源已停止时拒绝，新调用不能切换到其它对象来源。
func useManagedObjectStore[T any](managed *managedObjectStore, ctx context.Context, action func(*naobject.S3ObjectStore) (T, error)) (T, error) {
	var result T
	if managed == nil || managed.gate == nil {
		return result, naobject.ErrObjectClosed
	}
	err := managed.handle.Use(ctx, func(runtime applicationObjectStore) error {
		// 应用撤销资格后不得开始新请求，已经接纳的业务继续持有可排干原实例。
		if err := managed.gate.Admit(func() error {
			return nil
		}); err != nil {
			return err
		}
		var err error
		result, err = action(runtime.store)
		runtime.observe(ctx, err)
		return err
	})
	if errors.Is(err, ErrClosed) {
		return result, naobject.ErrObjectClosed
	}
	return result, err
}

// String 业务作用：使原应用和对象资源标识保持在不透明句柄内部。
// 参数说明: 无。
// 返回：固定类型摘要，不输出资源、目标或签名材料。
func (m managedObjectStore) String() string {
	return "napp.ObjectStore"
}

// GoString 业务作用：使详细诊断也不递归展开对象池的私有状态。
// 参数说明: 无。
// 返回：同一固定类型摘要。
func (m managedObjectStore) GoString() string {
	return m.String()
}
