package napp

import (
	"context"

	"nasa/nafka"
)

// SchemaByID 业务作用：在原应用的业务准入内读取此 Registry 的已批准定义。
// 参数说明：
// - ctx：本次查询等待范围，取消单个等待不会关闭共享 HTTP 请求。
// - id：所属 Registry 中已经批准的正 ID。
// 返回：独立定义或原 Registry 的查询错误。停止后拒绝新调用。
func (r *managedSchemaRegistry) SchemaByID(ctx context.Context, id int32) (nafka.RegisteredSchema, error) {
	return callSchemaRegistry(r, func(client *nafka.ConfluentSchemaRegistry) (nafka.RegisteredSchema, error) {
		return client.SchemaByID(ctx, id)
	})
}

// IsCompatible 业务作用：在原应用的调用责任内检查业务显式提交的 schema 兼容性。
// 参数说明：
// - ctx：本次调用的等待范围。
// - subject：此 Registry 内的目标主题。
// - version：已有定义的版本序号或 latest。
// - kind：候选定义的协议类型。
// - schema：业务提交的候选定义正文。
// 返回：Registry 确认的兼容结果、原操作错误或应用准入拒绝。
func (r *managedSchemaRegistry) IsCompatible(ctx context.Context, subject, version string, kind nafka.RegistrySchemaType, schema string) (bool, error) {
	return callSchemaRegistry(r, func(client *nafka.ConfluentSchemaRegistry) (bool, error) {
		return client.IsCompatible(ctx, subject, version, kind, schema)
	})
}

// Register 业务作用：在本名称自己的注册授权下提交候选定义，保留远端结果未知的边界。
// 参数说明：
// - ctx：调用者的等待范围。
// - subject：此 Registry 内接收定义的主题。
// - kind：候选定义的协议类型。
// - schema：要求登记的完整定义正文。
// 返回：远端确认的正 ID 或原失败。停止接纳后拒绝调用，已接纳的操作仍保留真实排干责任。
func (r *managedSchemaRegistry) Register(ctx context.Context, subject string, kind nafka.RegistrySchemaType, schema string) (int32, error) {
	return callSchemaRegistry(r, func(client *nafka.ConfluentSchemaRegistry) (int32, error) {
		return client.Register(ctx, subject, kind, schema)
	})
}

// callSchemaRegistry 业务作用：将方法接纳与应用撤权线性化，并让原方法栈退出前保持调用责任。
// 参数说明：
// - registry：原应用发布的固定 Registry 业务接口。
// - action：在锁外使用原客户端的同步读取或控制调用。
// 返回：业务操作原结果或当前应用准入错误。关闭后使用 Registry 统一关闭分类。
func callSchemaRegistry[T any](registry *managedSchemaRegistry, action func(*nafka.ConfluentSchemaRegistry) (T, error)) (T, error) {
	var zero T
	owner := registry.owner
	if err := owner.gate.Admit(func() error {
		// 和应用关门共用门禁，先登记已经接纳的调用，关闭时才有完整的等待范围。
		owner.calls.Add(1)
		return nil
	}); err != nil {
		if err == ErrClosed {
			return zero, nafka.ErrSchemaRegistryClosed
		}
		return zero, err
	}
	defer owner.calls.Done()
	return action(registry.client)
}

// String 业务作用：保护原 Registry、命名目录以及连接的私有设置。
// 参数说明: 无。
// 返回：固定类型描述。
func (r *managedSchemaRegistry) String() string {
	return "napp.ManagedSchemaRegistry"
}

// GoString 业务作用：详细格式化继续保持命名 Registry 的隐私边界。
// 参数说明: 无。
// 返回：与普通诊断相同的类型描述。
func (r *managedSchemaRegistry) GoString() string {
	return r.String()
}
