package napp

import (
	"context"

	"nasa/nafka"
)

// open 业务作用：把一个 Registry 的同代材料交给其独立 HTTP 池，确保配置、凭据与连接归属一致。
// 参数说明：
// - ctx：实际应用准备的期限。
// - snapshot：固定同代材料来源的配置句柄。
// 返回：验证通过的独立客户端；材料缺失、无效或准备取消时不发布客户端。
func (s schemaRegistrySpec) open(ctx context.Context, snapshot *ConfigSnapshot) (*nafka.ConfluentSchemaRegistry, error) {
	options := s.options
	credential := s.bearer
	if s.password != "" {
		credential = s.password
	}
	if credential != "" {
		secret, err := copyRegistrySecret(ctx, snapshot, credential, 4096)
		if err != nil {
			return nil, err
		}
		defer clear(secret)
		if s.bearer != "" {
			options.Authorization, err = nafka.NewSchemaRegistryBearer(string(secret))
		} else {
			options.Authorization, err = nafka.NewSchemaRegistryBasic(s.username, string(secret))
		}
		if err != nil {
			// 无效材料不能装入实际传输，且不回退到匿名或使用另一源的凭据。
			return nil, ErrSchemaRegistrySecret
		}
	}
	if s.tls {
		material := &nafka.SchemaRegistryTLS{}
		if s.ca != "" {
			ca, err := copyRegistrySecret(ctx, snapshot, s.ca, maxSchemaRegistryMaterial)
			if err != nil {
				return nil, err
			}
			defer clear(ca)
			material.CAPEM = ca
		}
		if s.identity != "" {
			identity, err := copyRegistrySecret(ctx, snapshot, s.identity, maxSchemaRegistryMaterial)
			if err != nil {
				return nil, err
			}
			defer clear(identity)
			material.IdentityPEM = identity
		}
		options.TLS = material
	}
	if err := ctx.Err(); err != nil {
		// 读取材料期间可能已经撤销准备资格，重新检查后才允许创建原连接池。
		return nil, err
	}
	return openSchemaRegistry(options)
}

// copyRegistrySecret 业务作用：从固定代次取得一个非空材料副本，限制实际认证或 PEM 读取范围。
// 参数说明：
// - ctx：本次应用准备所用的实际范围。
// - snapshot：已经固定的原配置及同代材料。
// - id：明确授予的同代材料身份。
// - limit：此材料在输送到 Registry 客户端之前的最大字节数。
// 返回：调用方负责清除的材料副本；失败清除可能取得的副本并返回固定错误。
func copyRegistrySecret(ctx context.Context, snapshot *ConfigSnapshot, id string, limit int) ([]byte, error) {
	data, found, err := snapshot.CopySecret(ctx, id)
	if cancelled := ctx.Err(); cancelled != nil {
		clear(data)
		return nil, cancelled
	}
	if err != nil || !found || len(data) == 0 || len(data) > limit {
		// 保留不可用材料的稳定分类，避免返回提供方、文件路径或材料身份。
		clear(data)
		return nil, ErrSchemaRegistrySecret
	}
	return data, nil
}
