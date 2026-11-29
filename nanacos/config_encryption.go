package nanacos

import (
	"context"
	"errors"
	"slices"
	"strings"
	"unicode/utf8"
)

// ErrConfigEncryption 表示已选加密插件无法完成配置材料转换。
var ErrConfigEncryption = errors.New("nanacos: config encryption operation failed")

// ConfigScope 是已经固定的 Nacos 文档身份，插件可以用这些字段绑定密文和数据密钥。
type ConfigScope struct {
	Namespace string
	Group     string
	DataID    string
}

// EncryptedConfig 保存需作为一套材料传输的密文和受保护数据密钥。
type EncryptedConfig struct {
	Content          string
	EncryptedDataKey string
}

// ConfigEncryptionPlugin 由宿主实现对一类文档的加密和解密，使用的密钥及算法由插件负责。
// Algorithm 与 cipher- 后的算法段精确匹配，重复算法按登记顺序使用第一项。
type ConfigEncryptionPlugin struct {
	Algorithm string
	Encrypt   func(context.Context, ConfigScope, string) (EncryptedConfig, error)
	Decrypt   func(context.Context, ConfigScope, EncryptedConfig) (string, error)
}

type configEncryptionPlugins []ConfigEncryptionPlugin

// freezeConfigEncryption 业务作用：在客户端创建时固定算法路由和插件顺序，配置正文不能注册算法。
// 参数说明：
// - plugins：宿主当前启用的算法和回调，调用期间保持稳定。
// 返回：插件目录的独立副本；名称无法作为一个算法段或缺少实际回调时拒绝。
func freezeConfigEncryption(plugins []ConfigEncryptionPlugin) (configEncryptionPlugins, error) {
	for _, plugin := range plugins {
		if !validConfigCoordinate(plugin.Algorithm, 128) || strings.Contains(plugin.Algorithm, "-") ||
			plugin.Encrypt == nil && plugin.Decrypt == nil {
			return nil, ErrConfigClient
		}
	}
	return slices.Clone(plugins), nil
}

// match 业务作用：从已经校验的文档名选择第一个明确声明的加解密插件。
// 参数说明：
// - dataID：文档实际标识，格式为 cipher-算法段-文档名。
// 返回：算法区分大小写，缺少加密前缀或没有配置插件时返回零值。
func (p configEncryptionPlugins) match(dataID string) ConfigEncryptionPlugin {
	name, prefixed := strings.CutPrefix(dataID, "cipher-")
	if !prefixed {
		return ConfigEncryptionPlugin{}
	}
	algorithm, _, _ := strings.Cut(name, "-")
	for _, plugin := range p {
		if algorithm == plugin.Algorithm {
			return plugin
		}
	}
	return ConfigEncryptionPlugin{}
}

// encode 业务作用：按确切文档名称转换待发布正文，共同确认密文与封装密钥后才允许提交。
// 参数说明：
// - ctx：插件转换和发起远端写入共用的剩余期限。
// - scope：当前已校验的文档身份。
// - content：待发布正文。
// 返回：已知加密插件成功时交付完整密文和封装密钥，失败无部分结果。未配置匹配算法时保留原文本，由服务端按其策略处理。
func (p configEncryptionPlugins) encode(ctx context.Context, scope ConfigScope, content string) (EncryptedConfig, error) {
	plugin := p.match(scope.DataID)
	if plugin.Algorithm == "" {
		return EncryptedConfig{Content: content}, nil
	}
	if plugin.Encrypt == nil {
		return EncryptedConfig{}, ErrConfigEncryption
	}
	// 转换失败不能回退为普通正文，否则配置服务可能持久化未获得加密确认的业务数据。
	sealed, err := plugin.Encrypt(ctx, scope, content)
	if err != nil || ctx.Err() != nil || strings.TrimSpace(sealed.Content) == "" || strings.TrimSpace(sealed.EncryptedDataKey) == "" ||
		!utf8.ValidString(sealed.Content) || !utf8.ValidString(sealed.EncryptedDataKey) ||
		len(sealed.Content) > configRPCBytes || len(sealed.EncryptedDataKey) > configRPCBytes-len(sealed.Content) {
		return EncryptedConfig{}, errors.Join(ErrConfigEncryption, ctx.Err())
	}
	return sealed, nil
}

// decode 业务作用：只有服务端同次提供封装密钥时才尝试解密，未解密正文不能进入配置候选。
// 参数说明：
// - ctx：加载流程中解密可使用的剩余时间。
// - scope：与所读密文及原 MD5 对应的完整文档身份。
// - sealed：服务端返回的正文和对应封装密钥。
// 返回：原普通正文或成功的解密文本；缺少可信算法、错误或取消时拒绝交付。
func (p configEncryptionPlugins) decode(ctx context.Context, scope ConfigScope, sealed EncryptedConfig) (string, error) {
	if sealed.EncryptedDataKey == "" {
		return sealed.Content, nil
	}
	if cause := ctx.Err(); cause != nil {
		return "", errors.Join(ErrConfigEncrypted, cause)
	}
	plugin := p.match(scope.DataID)
	if plugin.Decrypt == nil {
		return "", ErrConfigEncrypted
	}
	// 只有插件确认密文和封装密钥完整有效才交付明文，避免上层把无法解密材料解析为新配置。
	content, err := plugin.Decrypt(ctx, scope, sealed)
	if err != nil || ctx.Err() != nil || len(content) > configRPCBytes || !utf8.ValidString(content) {
		return "", errors.Join(ErrConfigEncrypted, ErrConfigEncryption, ctx.Err())
	}
	return content, nil
}
