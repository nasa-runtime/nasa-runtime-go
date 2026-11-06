package napp

import (
	"context"
	"log/slog"
	"time"
)

// ConfigSecretProviderKey 声明宿主允许读取的一个确切provider与key组合，不提供名称或key前缀授权。
type ConfigSecretProviderKey struct {
	// Provider 是固定注册表中的来源名称，1至64字节ASCII字母数字-_.。
	Provider string
	// Key 是该来源内的稳定引用，1至512字节有效UTF-8且无控制字符。
	Key string
}

// configSecretProviderContext 业务作用：为含活动provider的整代准备建立共同总期限，不因每个来源重新开始而延长预算。
// 参数说明：
// - ctx：宿主调用期限，早于15秒时沿用更早的期限。
// - specs：已经整批授权的活动声明；未活动provider不启动预算。
// 返回：存在provider时返回至多15秒的派生context和释放函数，否则保留原context并返回nil；期限不分离未结束的adapter或日志责任。
func configSecretProviderContext(ctx context.Context, specs []secretDeclaration) (context.Context, context.CancelFunc) {
	for _, spec := range specs {
		for _, fragment := range spec.fragments {
			if fragment.kind == "provider" {
				return context.WithTimeout(ctx, 15*time.Second)
			}
		}
	}
	return ctx, nil
}

// String 业务作用：阻止默认格式化将provider身份或key定位符写入普通日志。
// 参数说明: 无。
// 返回：固定类型名称。
func (k ConfigSecretProviderKey) String() string {
	return "napp.ConfigSecretProviderKey"
}

// GoString 业务作用：保持详细格式化中的外部引用保护。
// 参数说明: 无。
// 返回：固定类型名称。
func (k ConfigSecretProviderKey) GoString() string {
	return k.String()
}

// LogValue 业务作用：阻止结构化日志展开provider与key字段。
// 参数说明: 无。
// 返回：固定类型名称字符串。
func (k ConfigSecretProviderKey) LogValue() slog.Value {
	return slog.StringValue(k.String())
}

// MarshalJSON 业务作用：避免通用序列化把来源权限定位符当作普通公开配置输出。
// 参数说明: 无。
// 返回：固定空对象，不包含字段值。
func (k ConfigSecretProviderKey) MarshalJSON() ([]byte, error) {
	return []byte("{}"), nil
}
