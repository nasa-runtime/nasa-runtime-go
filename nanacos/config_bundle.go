package nanacos

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// ConfigRef 声明原配置文档、分组、缺席策略及交给下游的中性格式。
type ConfigRef struct {
	DataID        string
	Group         string
	Optional      bool
	FileExtension string
}

// ConfigBundleDocument 保留当前文档回执与读取时使用的完整引用。
type ConfigBundleDocument struct {
	Source ConfigRef
	ConfigDocument
}

// ConfigBundle 按原覆盖顺序保存实际存在的配置文档。
type ConfigBundle struct {
	Documents []ConfigBundleDocument
}

// FetchMany 业务作用：按原声明顺序串行读取配置集合，在全部确认后交付下游候选。
// 参数说明：
// - ctx：整组调用共享的期限，每份文档仍受原请求上限约束。
// - refs：原覆盖顺序的文档引用，空白分组使用客户端默认组，格式交给下游解释。
// 返回：原顺序的完整集合，重复引用保持原位置。可选缺席跳过，必需缺席或任一失败返回零结果。
func (c *ConfigClient) FetchMany(ctx context.Context, refs []ConfigRef) (ConfigBundle, error) {
	if c == nil || c.http == nil {
		return ConfigBundle{}, ErrConfigClient
	}
	if ctx == nil {
		return ConfigBundle{}, ErrConfigRequest
	}
	if cause := ctx.Err(); cause != nil {
		return ConfigBundle{}, errors.Join(ErrConfigRequest, cause)
	}
	plan := slices.Clone(refs)
	// 先冻结所有引用和最终分组，非法后段不能先触发任何凭据获取或部分网络读取。
	for index := range plan {
		ref := &plan[index]
		if strings.TrimSpace(ref.Group) == "" {
			ref.Group = c.group
		}
		if !validConfigCoordinate(ref.DataID, 256) || !validConfigCoordinate(ref.Group, 128) {
			return ConfigBundle{}, fmt.Errorf("nanacos: config bundle document %d: %w", index, ErrConfigReference)
		}
	}
	documents := make([]ConfigBundleDocument, 0, len(plan))
	for index, ref := range plan {
		value, found, err := c.FetchOptional(ctx, ref.DataID, ref.Group)
		if err == nil && !found && !ref.Optional {
			err = ErrConfigMissing
		}
		if err != nil {
			return ConfigBundle{}, fmt.Errorf("nanacos: config bundle document %d: %w", index, err)
		}
		if found {
			documents = append(documents, ConfigBundleDocument{
				Source:         ref,
				ConfigDocument: value,
			})
		}
	}
	if cause := ctx.Err(); cause != nil {
		return ConfigBundle{}, errors.Join(ErrConfigRequest, cause)
	}
	// 整组候选只能在最后一次读取及取消检查完成后交付，后段失败不能替换应用的旧配置。
	return ConfigBundle{Documents: documents}, nil
}
