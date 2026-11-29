// Package configboot 把已授权的配置中心声明绑定到有序远端文档。
package configboot

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"nasa/naml"
	"nasa/nanacos"
)

var (
	// ErrNacosImportPlan 表示远端导入声明、最终身份或格式无效。
	ErrNacosImportPlan = errors.New("config-boot: invalid Nacos import plan")
	// ErrNacosImportBundle 表示候选文档和冻结计划不一致。
	ErrNacosImportBundle = errors.New("config-boot: Nacos import bundle does not match")
)

// NacosImportDefaults 声明本次引导的默认分组和正文格式。
type NacosImportDefaults struct {
	Group         string
	FileExtension string
}

// NacosImportPlan 保留下游原导入位置和已完成校验的远端引用。
type NacosImportPlan struct {
	slots []nacosImportSlot
}

type nacosImportSlot struct {
	index  int
	ref    nanacos.ConfigRef
	format naml.SourceFormat
}

// NacosImportDocument 将实际原文绑定到唯一导入位置和声明格式。
type NacosImportDocument struct {
	ImportIndex int
	Format      naml.SourceFormat
	Reference   nanacos.ConfigRef
	Document    nanacos.ConfigDocument
}

// NewNacosImportSource 业务作用：把受信 Nacos 客户端绑定为 naml 混合装配使用的远端原文能力。
// 参数说明：
// - client：宿主准备好的固定配置中心客户端，宿主负责原网络寿命。
// - defaults：已确定的引导默认分组和格式。
// 返回：可由 FileConfigOptions 注入的来源。每轮只读取当前授权计划，失败时返回零材料。
func NewNacosImportSource(client *nanacos.ConfigClient, defaults NacosImportDefaults) (naml.RemoteImportSource, error) {
	if client == nil {
		return nil, ErrNacosImportPlan
	}
	return nacosImportSource(client.FetchMany, defaults), nil
}

// NewNacosRPCImportSource 业务作用：通过已经登记的原生 Nacos 会话按冻结声明取得混合装配材料。
// 参数说明：
// - client：宿主已取得且在全部装配期间保持有效的原生配置会话。
// - defaults：本地引导确定的分组和正文格式。
// 返回：从原会话读取整组并验证位置的适配器；nil 会话拒绝。
func NewNacosRPCImportSource(client *nanacos.ConfigRPC, defaults NacosImportDefaults) (naml.RemoteImportSource, error) {
	if client == nil {
		return nil, ErrNacosImportPlan
	}
	return nacosImportSource(client.FetchMany, defaults), nil
}

// nacosImportSource 业务作用：统一配置传输的整组读取、身份匹配和配置加载器的原文交付。
// 参数说明：
// - fetchMany：当前固定来源的整组查询。
// - defaults：已确定的同一声明分组及内容格式。
// 返回：按每轮授权计划执行的宿主适配器，任何失败不交付部分正文。
func nacosImportSource(fetchMany func(context.Context, []nanacos.ConfigRef) (nanacos.ConfigBundle, error), defaults NacosImportDefaults) naml.RemoteImportSource {
	return func(ctx context.Context, original *naml.ImportPlan) ([]naml.RemoteImportDocument, error) {
		plan, err := NewNacosImportPlan(original, defaults)
		if err != nil {
			return nil, err
		}
		bundle, err := fetchMany(ctx, plan.References())
		if err != nil {
			return nil, err
		}
		return plan.RemoteDocuments(ctx, bundle)
	}
}

// RemoteDocuments 业务作用：让首拉与监听取得的完整组经过相同身份和格式检查后交给配置加载器。
// 参数说明：
// - ctx：材料匹配和逐份对应的取消与期限。
// - bundle：来自原会话本轮已完整取得的配置组。
// 返回：原声明位置及同次正文，任何错误或取消均无部分结果。
func (plan *NacosImportPlan) RemoteDocuments(ctx context.Context, bundle nanacos.ConfigBundle) ([]naml.RemoteImportDocument, error) {
	if ctx == nil {
		return nil, ErrNacosImportPlan
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	matched, err := plan.Match(bundle)
	if err != nil {
		return nil, err
	}
	documents := make([]naml.RemoteImportDocument, 0, len(matched))
	for _, item := range matched {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		documents = append(documents, naml.RemoteImportDocument{
			ImportIndex: item.ImportIndex,
			DataID:      item.Reference.DataID,
			Group:       item.Reference.Group,
			Format:      item.Format,
			Content:     item.Document.Content,
			Version:     item.Document.MD5,
		})
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return documents, nil
}

// NewNacosImportPlan 业务作用：从授权导入清单冻结远端身份、优先级位置和唯一解码格式。
// 参数说明：
// - imports：naml.ImportPlanner 交付的有序声明。
// - defaults：未显式配置的分组及格式，空值分别采用 DEFAULT_GROUP 和 yaml。
// 返回：独立匹配计划。空身份、格式无效或相同分组与文档身份重复时整体拒绝，无网络访问。
func NewNacosImportPlan(imports *naml.ImportPlan, defaults NacosImportDefaults) (*NacosImportPlan, error) {
	if imports == nil {
		return nil, ErrNacosImportPlan
	}
	if strings.TrimSpace(defaults.Group) == "" {
		defaults.Group = "DEFAULT_GROUP"
	}
	if strings.TrimSpace(defaults.FileExtension) == "" {
		defaults.FileExtension = "yaml"
	}
	plan := &NacosImportPlan{}
	seen := make(map[[2]string]struct{})
	for index, entry := range imports.Entries() {
		if entry.Kind() != naml.NacosImport {
			continue
		}
		dataID, group, extension := entry.Remote()
		if group == "" {
			group = defaults.Group
		}
		if extension == "" {
			extension = strings.TrimSpace(defaults.FileExtension)
		}
		format := nacosImportFormat(extension)
		if dataID == "" || strings.TrimSpace(group) != group || format == "" {
			return nil, fmt.Errorf("config-boot: import %d: %w", index, ErrNacosImportPlan)
		}
		identity := [2]string{group, dataID}
		if _, duplicate := seen[identity]; duplicate {
			// 每份原身份只拥有一个覆盖位置，防止返回材料在重复声明之间被解释成不同格式。
			return nil, fmt.Errorf("config-boot: import %d: %w", index, ErrNacosImportPlan)
		}
		seen[identity] = struct{}{}
		plan.slots = append(plan.slots, nacosImportSlot{
			index: index,
			ref: nanacos.ConfigRef{
				DataID:        dataID,
				Group:         group,
				Optional:      entry.Optional(),
				FileExtension: extension,
			},
			format: format,
		})
	}
	return plan, nil
}

// References 业务作用：交付按原布局投影的远端查询清单。
// 参数说明: 无。
// 返回：独立引用切片，宿主修改副本不会调整原计划。
func (plan *NacosImportPlan) References() []nanacos.ConfigRef {
	if plan == nil {
		return nil
	}
	refs := make([]nanacos.ConfigRef, len(plan.slots))
	for index, slot := range plan.slots {
		refs[index] = slot.ref
	}
	return refs
}

// Fetch 业务作用：从宿主选定的同一配置服务读取原引用并匹配回固定导入位置。
// 参数说明：
// - ctx：整个远端读取和材料交付的期限。
// - client：已经配置好目标命名空间的 Nacos 客户端。
// 返回：有序已匹配的原文。任何源读取或匹配失败均不返回部分配置。
func (plan *NacosImportPlan) Fetch(ctx context.Context, client *nanacos.ConfigClient) ([]NacosImportDocument, error) {
	if plan == nil {
		return nil, ErrNacosImportPlan
	}
	bundle, err := client.FetchMany(ctx, plan.References())
	if err != nil {
		return nil, err
	}
	documents, err := plan.Match(bundle)
	if err != nil {
		return nil, err
	}
	if cause := ctx.Err(); cause != nil {
		return nil, cause
	}
	return documents, nil
}

// Match 业务作用：确认候选配置包只交付原计划允许的身份、顺序和格式。
// 参数说明：
// - bundle：已经由固定来源取得的远端文档。
// 返回：匹配文档及其原位置。可选缺席无记录，其余缺失、乱序、多余或改变格式时拒绝整包。
func (plan *NacosImportPlan) Match(bundle nanacos.ConfigBundle) ([]NacosImportDocument, error) {
	if plan == nil {
		return nil, ErrNacosImportPlan
	}
	matched := make([]NacosImportDocument, 0, min(len(plan.slots), len(bundle.Documents)))
	next := 0
	for _, slot := range plan.slots {
		if next == len(bundle.Documents) || bundle.Documents[next].Source.DataID != slot.ref.DataID ||
			bundle.Documents[next].Source.Group != slot.ref.Group {
			if slot.ref.Optional {
				continue
			}
			return nil, fmt.Errorf("config-boot: import %d: %w", slot.index, ErrNacosImportBundle)
		}
		document := bundle.Documents[next]
		// 解析格式由本地声明决定，不能从远端元数据、正文内容或其它位置推断。
		if nacosImportFormat(document.Source.FileExtension) != slot.format {
			return nil, fmt.Errorf("config-boot: import %d: %w", slot.index, ErrNacosImportBundle)
		}
		matched = append(matched, NacosImportDocument{
			ImportIndex: slot.index,
			Format:      slot.format,
			Reference:   slot.ref,
			Document:    document.ConfigDocument,
		})
		next++
	}
	if next != len(bundle.Documents) {
		return nil, ErrNacosImportBundle
	}
	return matched, nil
}

// nacosImportFormat 业务作用：把实际导入格式声明投影到唯一的配置解码器。
// 参数说明：
// - extension：配置声明或已匹配引用携带的扩展名。
// 返回：支持的 JSON、YAML 或 TOML 格式，未知值返回空。
func nacosImportFormat(extension string) naml.SourceFormat {
	switch strings.ToLower(strings.TrimSpace(extension)) {
	case "json":
		return naml.JSONSource
	case "yaml", "yml":
		return naml.YAMLSource
	case "toml":
		return naml.TOMLSource
	default:
		return ""
	}
}
