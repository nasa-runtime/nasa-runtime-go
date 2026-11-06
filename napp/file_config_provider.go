package napp

import (
	"context"

	"nasa/naml"
	"nasa/nasecret"
)

// prepareProviderControls 业务作用：先确认本地provider启用状态，再保护停用项的其它字段，避免整体控制选择提前消费连接材料。
// 参数说明：
// - ctx：子项枚举、启用依赖求值和策略冻结的取消与期限。
// - prepared：同次本地引导与固定导入证据，派生后仍由其Finish执行来源复验。
// 返回：enabled保持严格布尔语义的准备句柄；目录或启用状态非法时在读取导入正文前拒绝，不创建adapter或读取bootstrap凭据。
func prepareProviderControls(ctx context.Context, prepared *naml.PreparedFileConfig) (*naml.PreparedFileConfig, error) {
	names, exists, err := prepared.Children(ctx, "secret_providers")
	if err != nil {
		return nil, err
	}
	if !exists || len(names) == 0 {
		return prepared, nil
	}
	if len(names) > nasecret.MaxProviders {
		return nil, ErrSecretProviderDeclarationsLimit
	}
	var protected []string
	protectionBytes := 0
	hints := make(map[string]naml.ValueHint, len(names))
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !secretReferenceText(name, 64) || !secretASCIIName(name) {
			return nil, ErrSecretProviderDeclarationsInvalid
		}
		path := "secret_providers." + name
		children, _, err := prepared.Children(ctx, path)
		if err != nil {
			return nil, err
		}
		enabledPath := path + ".enabled"
		selected, err := prepared.SelectPresent(ctx, []string{enabledPath})
		if err != nil {
			return nil, err
		}
		active := false
		if value, exists := selected.Values()[enabledPath]; exists {
			switch enabled := value.(type) {
			case bool:
				active = enabled
			case string:
				if enabled != "true" && enabled != "false" {
					return nil, ErrSecretProviderDeclarationsInvalid
				}
				active = enabled == "true"
			default:
				return nil, ErrSecretProviderDeclarationsInvalid
			}
		}
		hints[enabledPath] = naml.ScalarHint
		if active {
			continue
		}
		// 只留下已确认的enabled解释权，其余直接字段连同后代都受保护，已有子提示不能恢复停用材料访问。
		for _, child := range children {
			if child == "enabled" {
				continue
			}
			field := path + "." + child
			if len(protected) == naml.MaxSelectionPaths || len(field) > naml.MaxSelectionPathBytes-protectionBytes {
				return nil, ErrSecretProviderDeclarationsLimit
			}
			protectionBytes += len(field)
			protected = append(protected, field)
		}
	}
	if len(protected) > 0 {
		prepared, err = prepared.Protect(ctx, protected)
		if err != nil {
			return nil, err
		}
	}
	return prepared.WithHints(ctx, hints)
}
