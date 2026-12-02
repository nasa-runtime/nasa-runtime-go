package napp

import (
	"cmp"
	"context"
	"log/slog"
	"maps"
	"slices"
	"time"

	"nasa/nasecret"
)

// prepareManagedConfigSecrets 业务作用：在本轮材料准备中独占实际使用的 Vault/OpenBao 提供器。
// 参数说明：
// - ctx：全部本地引导、网络读取和交付前检查共用的取消与期限。
// - generation：本轮独立材料代号。
// - declarations：含同一候选配置的完整材料声明。
// - specs：已全量检查活动身份、来源和容量的规格。
// 返回：材料完整且所有私有提供器均退役时交付快照；失败清除未交付材料。
func (r *ConfigSecretResolver) prepareManagedConfigSecrets(ctx context.Context, generation uint64, declarations *SecretDeclarations, specs []secretDeclaration) (snapshot *nasecret.SecretSnapshot, err error) {
	names := make(map[string]struct{})
	bindings := make(map[ConfigSecretProviderKey]*nasecret.ProviderFragment)
	for _, spec := range specs {
		for _, fragment := range spec.fragments {
			if fragment.kind == "provider" {
				names[fragment.reference] = struct{}{}
				key := ConfigSecretProviderKey{
					Provider: fragment.reference,
					Key:      fragment.key,
				}
				bindings[key] = nil
			}
		}
	}
	if len(names) == 0 {
		return r.prepareConfigSecrets(ctx, generation, declarations, specs)
	}
	plan, err := ParseSecretProviderDeclarations(ctx, declarations.source)
	if err != nil {
		return nil, err
	}
	// 仅从同一候选选取已授权且实际使用的提供器，停用和未引用声明不会读取引导凭据。
	owned, err := r.managedProviders.Build(ctx, plan, slices.Sorted(maps.Keys(names)))
	if err != nil {
		return nil, err
	}
	defer func() {
		delivered := false
		defer func() {
			if !delivered && snapshot != nil {
				snapshot.Destroy()
				snapshot = nil
			}
		}()
		// 请求视图只持有材料快照，发布前结束引导凭据、网络资源和旧绑定的责任。
		if closeErr := owned.Close(context.Background()); err == nil {
			err = closeErr
		}
		delivered = err == nil
	}()
	registry := owned.Registry()
	keys := slices.Collect(maps.Keys(bindings))
	slices.SortFunc(keys, func(a, b ConfigSecretProviderKey) int {
		return cmp.Or(cmp.Compare(a.Provider, b.Provider), cmp.Compare(a.Key, b.Key))
	})
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		bindings[key], err = registry.Bind(key.Provider, key.Key)
		if err != nil {
			return nil, err
		}
	}
	bound := *r
	bound.providers = bindings
	return bound.prepareConfigSecrets(ctx, generation, declarations, specs)
}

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
