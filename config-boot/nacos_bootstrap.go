package configboot

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"

	"nasa/naml"
)

// ErrNacosBootstrap 表示本地开关、连接字段或导入声明没有形成有效引导配置。
var ErrNacosBootstrap = errors.New("config-boot: invalid Nacos bootstrap")

// NacosBootstrap 保存本地引导给宿主的连接选项与独立导入声明。
type NacosBootstrap struct {
	Enabled       bool              `naml:"enabled"`
	ServerAddr    string            `naml:"server_addr,optional"`
	Namespace     string            `naml:"namespace,optional"`
	Group         string            `naml:"group,optional"`
	AppName       string            `naml:"app_name,optional"`
	DiscoveryIP   *string           `naml:"discovery_ip"`
	Username      string            `naml:"username,optional"`
	Password      string            `naml:"password,optional"`
	FileExtension *string           `naml:"file_extension"`
	Imports       []NacosImportSpec `naml:"imports,optional"`
}

// NacosImportSpec 描述一份配置文档，optional 必须在严格引导声明中明确给出。
type NacosImportSpec struct {
	DataID        string  `naml:"data_id"`
	Group         *string `naml:"group"`
	FileExtension *string `naml:"file_extension"`
	Optional      bool    `naml:"optional"`
}

// PrepareNacos 业务作用：在任何远端业务读取前裁决 Nacos 启用资格，按原优先级冻结配置中心和文件声明。
// 参数说明：
// - ctx：本地引导、选择性求值、严格绑定和来源计划校验的取消和期限。
// - loader：已固定环境与宿主来源权限的文件加载器。
// 返回：绑定同一份本地证据的装配计划和供宿主建连的引导值；关闭时返回缺省连接值，声明不满足时无候选。
func PrepareNacos(ctx context.Context, loader *naml.FileConfigLoader) (*naml.PreparedFileConfig, NacosBootstrap, error) {
	const enabledPath = "nacos.enabled"
	prepared, err := loader.PrepareRemote(ctx)
	if err != nil {
		return nil, NacosBootstrap{}, err
	}
	selected, err := prepared.SelectPresent(ctx, []string{enabledPath})
	if err != nil {
		return nil, NacosBootstrap{}, err
	}
	boot := NacosBootstrap{Group: "DEFAULT_GROUP"}
	value, declared := selected.Values()[enabledPath]
	if declared {
		switch enabled := value.(type) {
		case bool:
			boot.Enabled = enabled
		case string:
			if enabled != "true" && enabled != "false" {
				return nil, NacosBootstrap{}, ErrNacosBootstrap
			}
			boot.Enabled = enabled == "true"
		default:
			return nil, NacosBootstrap{}, ErrNacosBootstrap
		}
	}
	if !boot.Enabled {
		// 关闭状态不得接受有远端副作用的计划，也不需要读取无关连接或凭据表达式。
		for _, entry := range prepared.Imports().Entries() {
			if entry.Kind() == naml.NacosImport {
				return nil, NacosBootstrap{}, ErrNacosBootstrap
			}
		}
		protected, err := protectDisabledNacos(ctx, prepared, declared)
		if err != nil {
			return nil, NacosBootstrap{}, err
		}
		return protected, boot, nil
	}
	selected, err = prepared.Select(ctx, []string{"nacos"})
	if err != nil {
		return nil, NacosBootstrap{}, err
	}
	section, valid := selected.Values()["nacos"].(map[string]any)
	if !valid {
		return nil, NacosBootstrap{}, ErrNacosBootstrap
	}
	boot, declarations, err := bindNacosBootstrap(ctx, section)
	if err != nil {
		return nil, NacosBootstrap{}, err
	}
	prepared, err = prepared.PrependRemoteImports(ctx, declarations)
	if err != nil {
		return nil, NacosBootstrap{}, err
	}
	plan, err := NewNacosImportPlan(prepared.Imports(), boot.ImportDefaults())
	if err != nil {
		return nil, NacosBootstrap{}, err
	}
	// 启用开关必须对应至少一个已校验的文档身份，避免空计划被当作有效的远端启动。
	if len(plan.slots) == 0 {
		return nil, NacosBootstrap{}, ErrNacosBootstrap
	}
	return prepared, boot, nil
}

// protectDisabledNacos 业务作用：保留已裁决开关的求值权限，保护停用组件的其它字段和所有后代。
// 参数说明：
// - ctx：原始结构枚举和保护策略冻结的取消与期限。
// - prepared：当前已确认关闭的引导证据。
// - declared：开关是否在树中出现；缺少时可以保护整个段。
// 返回：同证据的保护句柄，无需访问任何连接依赖；非法可寻址字段拒绝。
func protectDisabledNacos(ctx context.Context, prepared *naml.PreparedFileConfig, declared bool) (*naml.PreparedFileConfig, error) {
	if !declared {
		return prepared.Protect(ctx, []string{"nacos"})
	}
	keys, _, err := prepared.Children(ctx, "nacos")
	if err != nil {
		return nil, err
	}
	paths := make([]string, 0, len(keys))
	for _, key := range keys {
		if key == "enabled" {
			continue
		}
		quoted, err := json.Marshal(key)
		if err != nil {
			return nil, ErrNacosBootstrap
		}
		paths = append(paths, "nacos["+string(quoted)+"]")
	}
	protected, err := prepared.Protect(ctx, paths)
	if err != nil {
		return nil, err
	}
	return protected.WithHints(ctx, map[string]naml.ValueHint{"nacos.enabled": naml.ScalarHint})
}

// bindNacosBootstrap 业务作用：严格解释已启用的本地声明，要求导入条目提供原生布尔和显式远端身份。
// 参数说明：
// - ctx：声明逐项检查与结构绑定的取消和期限。
// - section：已经求值的 nacos 段。
// 返回：独立连接值与可交由 naml 统一计费的来源声明；未知字段、空身份和非法类型拒绝。
func bindNacosBootstrap(ctx context.Context, section map[string]any) (NacosBootstrap, []naml.RemoteImportDeclaration, error) {
	if value, exists := section["imports"]; exists {
		items, valid := value.([]any)
		if !valid {
			return NacosBootstrap{}, nil, ErrNacosBootstrap
		}
		for _, item := range items {
			if err := ctx.Err(); err != nil {
				return NacosBootstrap{}, nil, err
			}
			fields, valid := item.(map[string]any)
			if !valid {
				return NacosBootstrap{}, nil, ErrNacosBootstrap
			}
			if _, valid := fields["optional"].(bool); !valid {
				return NacosBootstrap{}, nil, ErrNacosBootstrap
			}
			for _, key := range []string{"data_id", "group", "file_extension"} {
				value, exists := fields[key]
				if key != "data_id" && !exists {
					continue
				}
				text, valid := value.(string)
				if !valid || strings.TrimSpace(text) == "" {
					return NacosBootstrap{}, nil, ErrNacosBootstrap
				}
			}
		}
	}
	binder, err := naml.NewBinder(naml.BindOptions{})
	if err != nil {
		return NacosBootstrap{}, nil, err
	}
	var boot NacosBootstrap
	if _, err := binder.Bind(ctx, section, &boot); err != nil {
		if ctx.Err() != nil {
			return NacosBootstrap{}, nil, ctx.Err()
		}
		return NacosBootstrap{}, nil, ErrNacosBootstrap
	}
	if _, present := section["group"]; !present {
		boot.Group = "DEFAULT_GROUP"
	}
	declarations := make([]naml.RemoteImportDeclaration, 0, len(boot.Imports))
	for _, item := range boot.Imports {
		declaration := naml.RemoteImportDeclaration{
			DataID:   item.DataID,
			Optional: item.Optional,
		}
		if item.Group != nil {
			declaration.Group = *item.Group
		}
		if item.FileExtension != nil {
			declaration.FileExtension = *item.FileExtension
		}
		declarations = append(declarations, declaration)
	}
	return boot, declarations, nil
}

// ImportDefaults 业务作用：以本地引导中已绑定的缺省分组和正文格式创建同源适配器选项。
// 参数说明: 无。
// 返回：用于远端计划与读取的独立选项，未指定格式时交由适配器采用 YAML。
func (b NacosBootstrap) ImportDefaults() NacosImportDefaults {
	defaults := NacosImportDefaults{Group: b.Group}
	if b.FileExtension != nil {
		defaults.FileExtension = *b.FileExtension
	}
	return defaults
}

// ValidateConnectionEnabled 业务作用：在建连前确认启动已启用配置中心并声明了地址。
// 参数说明: 无。
// 返回：已启用且非空白地址时成功，网络可达性由宿主实际建连确认。
func (b NacosBootstrap) ValidateConnectionEnabled() error {
	if !b.Enabled || strings.TrimSpace(b.ServerAddr) == "" {
		return ErrNacosBootstrap
	}
	return nil
}

// String 业务作用：提供不暴露连接材料及远端身份的默认文本表示。
// 参数说明: 无。
// 返回：固定类型名。
func (b NacosBootstrap) String() string {
	return "NacosBootstrap"
}

// GoString 业务作用：阻止格式化引导结构时显示配置连接材料和凭据。
// 参数说明: 无。
// 返回：与普通文本一致的固定类型名。
func (b NacosBootstrap) GoString() string {
	return b.String()
}

// LogValue 业务作用：只为结构化日志交付有限的启动状态。
// 参数说明: 无。
// 返回：开关和声明数量，不输出地址、用户名、密码或远端身份。
func (b NacosBootstrap) LogValue() slog.Value {
	return slog.GroupValue(slog.Bool("enabled", b.Enabled), slog.Int("imports", len(b.Imports)))
}
