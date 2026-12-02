package napp

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"sort"
	"strings"

	"nasa/naml"
	"nasa/nasecret"
)

var (
	// ErrConfigSecretInvalid 表示宿主策略、代号或输入计划无效，不开始材料准备。
	ErrConfigSecretInvalid = errors.New("napp: invalid configuration secret plan")
	// ErrConfigSecretDenied 表示活动声明引用了未授权的确切来源身份，整批不读取材料。
	ErrConfigSecretDenied = errors.New("napp: configuration secret access denied")
	// ErrConfigSecretMissing 表示选中的声明缺失、授权配置路径不是字符串，或固定环境快照中没有对应值。
	ErrConfigSecretMissing = errors.New("napp: configuration secret input missing")
	// ErrConfigSecretCapacity 表示宿主元数据或活动声明的累计解码上限超过固定预算。
	ErrConfigSecretCapacity = errors.New("napp: configuration secret capacity exceeded")
)

// ConfigSecretOptions 由宿主指定活动身份、确切配置路径、环境、文件及provider权限，候选正文不能扩大这些权限。
type ConfigSecretOptions struct {
	// IDs 是最多256个明确活动的材料ID；空列表表示不准备材料，不隐式选择全部声明。
	IDs []string
	// Paths 是最多8192个允许读取的确切config_path，不提供前缀匹配；与IDs、EnvNames、FilePaths及ProviderKeys全部字段原文累计最多1MiB。
	Paths []string
	// Environment 是宿主显式提供的固定环境快照；只有EnvNames非空才保留，绝不隐式捕获当前进程环境。
	Environment *naml.Environment
	// EnvNames 最多4096个确切环境名称，每项沿材料声明的255字节ASCII规则；默认空集合禁止env分片。
	// 原Environment回退名单存在时只能取其子集，不能覆盖或扩大它。
	EnvNames []string
	// FileRoot 是宿主通过os.OpenRoot取得的固定文件根，只有FilePaths非空才保留；须保持句柄不被覆盖且在全部调用结束后关闭。
	FileRoot *os.Root
	// FilePaths 是最多8192个确切规范相对路径，每项最多4096字节；默认空集合禁止file分片，不按目录前缀授权。
	FilePaths []string
	// Providers 是宿主独立初始化的固定注册表；只有ProviderKeys非空时才从中绑定，候选不能取得整个注册表权限。
	Providers *nasecret.ProviderRegistry
	// ManagedProviders 使用同代冻结声明和独立宿主授信装配活动提供器，与 Providers 互斥。
	ManagedProviders *SecretProviderBuilder
	// ProviderKeys 最多8192个明确允许的(provider,key)组合，重复组合拒绝；默认空集合禁止provider分片。
	ProviderKeys []ConfigSecretProviderKey
	// Bytes 为0时采用16MiB，显式范围1至64MiB；按活动声明的max_bytes总和预约，不按实际短值绕过。
	Bytes int
}

// ConfigSecretResolver 冻结材料身份及配置、环境、文件和provider权限，可用于多个候选且不持有发布权。
// 文件与provider内容在每次Resolve时读取，不查询当前进程环境；取消不把同步读取、关闭、解码、清除或日志责任转给后台。
type ConfigSecretResolver struct {
	ids              []string
	allowed          map[string]struct{}
	environment      *naml.Environment
	envNames         map[string]struct{}
	fileRoot         *os.Root
	filePaths        map[string]struct{}
	providers        map[ConfigSecretProviderKey]*nasecret.ProviderFragment
	managedProviders *SecretProviderBuilder
	bytes            int
}

// NewConfigSecretResolver 业务作用：在接收候选之前固定活动材料及全部来源权限，防止热更声明扩大访问范围。
// 参数说明：
// - ctx：逐身份及来源权限冻结、交付前的取消与期限。
// - options：宿主提供的完整策略，调用期间保持列表与来源句柄稳定；零Bytes采用16MiB，空IDs明确选择空集合。
// 返回：复制并校验后的不可变准备器；重复项、非法声明或超额整批拒绝，不读取任何配置正文或外部来源。
func NewConfigSecretResolver(ctx context.Context, options ConfigSecretOptions) (result *ConfigSecretResolver, err error) {
	defer func() {
		observeConfigSecret(0, result != nil && err == nil, err)
	}()
	if ctx == nil {
		return nil, ErrConfigSecretInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if options.Bytes == 0 {
		options.Bytes = nasecret.MaxBytes
	}
	if options.Bytes < 1 || options.Bytes > nasecret.MaxSnapshotBytes {
		return nil, ErrConfigSecretInvalid
	}
	if options.ManagedProviders != nil && (options.Providers != nil || options.ManagedProviders.access == nil) {
		return nil, ErrConfigSecretInvalid
	}
	if len(options.IDs) > MaxSecretDeclarations || len(options.Paths) > 8192 || len(options.EnvNames) > naml.MaxEnvironmentEntries || len(options.FilePaths) > 8192 || len(options.ProviderKeys) > 8192 {
		return nil, ErrConfigSecretCapacity
	}
	remaining := MaxSecretMetadataBytes
	for _, list := range [][]string{options.IDs, options.Paths, options.EnvNames, options.FilePaths} {
		for _, text := range list {
			if len(text) > remaining {
				return nil, ErrConfigSecretCapacity
			}
			remaining -= len(text)
		}
	}
	for _, reference := range options.ProviderKeys {
		for _, text := range []string{reference.Provider, reference.Key} {
			if len(text) > remaining {
				return nil, ErrConfigSecretCapacity
			}
			remaining -= len(text)
		}
	}
	resolver := &ConfigSecretResolver{
		ids:     make([]string, 0, len(options.IDs)),
		allowed: make(map[string]struct{}, len(options.Paths)),
		bytes:   options.Bytes,
	}
	if options.ManagedProviders != nil {
		builder := *options.ManagedProviders
		resolver.managedProviders = &builder
	}
	seen := make(map[string]struct{}, len(options.IDs))
	for _, id := range options.IDs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !validApplicationSecretID(id) {
			return nil, ErrConfigSecretInvalid
		}
		if _, exists := seen[id]; exists {
			return nil, ErrConfigSecretInvalid
		}
		frozen := strings.Clone(id)
		seen[frozen] = struct{}{}
		resolver.ids = append(resolver.ids, frozen)
	}
	sort.Strings(resolver.ids)
	for _, path := range options.Paths {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !validSecretConfigPath(path) {
			return nil, ErrConfigSecretInvalid
		}
		if _, exists := resolver.allowed[path]; exists {
			return nil, ErrConfigSecretInvalid
		}
		resolver.allowed[strings.Clone(path)] = struct{}{}
	}
	if len(options.EnvNames) > 0 {
		if options.Environment == nil {
			return nil, ErrConfigSecretInvalid
		}
		resolver.envNames = make(map[string]struct{}, len(options.EnvNames))
		for _, name := range options.EnvNames {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if !validSecretEnvironmentName(name) {
				return nil, ErrConfigSecretInvalid
			}
			if _, duplicate := resolver.envNames[name]; duplicate {
				return nil, ErrConfigSecretInvalid
			}
			resolver.envNames[strings.Clone(name)] = struct{}{}
		}
		// 收窄已有快照的查询权，不调用替换白名单的入口，也不检查值；宿主后续修改进程环境不影响本实例。
		resolver.environment, err = options.Environment.NarrowFallback(options.EnvNames...)
		if err != nil {
			return nil, err
		}
	}
	if len(options.FilePaths) > 0 {
		if options.FileRoot == nil {
			return nil, ErrConfigSecretInvalid
		}
		resolver.filePaths = make(map[string]struct{}, len(options.FilePaths))
		for _, path := range options.FilePaths {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if !validSecretFilePath(path) {
				return nil, ErrConfigSecretInvalid
			}
			if _, duplicate := resolver.filePaths[path]; duplicate {
				return nil, ErrConfigSecretInvalid
			}
			resolver.filePaths[strings.Clone(path)] = struct{}{}
		}
		// 根能力只借用，不通过路径重新打开；候选不能改写根目录或把文件路径名单变成目录前缀权限。
		resolver.fileRoot = options.FileRoot
	}
	if len(options.ProviderKeys) > 0 {
		if options.Providers == nil && resolver.managedProviders == nil {
			return nil, ErrConfigSecretInvalid
		}
		resolver.providers = make(map[ConfigSecretProviderKey]*nasecret.ProviderFragment, len(options.ProviderKeys))
		for _, reference := range options.ProviderKeys {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if _, duplicate := resolver.providers[reference]; duplicate {
				return nil, ErrConfigSecretInvalid
			}
			frozen := ConfigSecretProviderKey{
				Provider: strings.Clone(reference.Provider),
				Key:      strings.Clone(reference.Key),
			}
			// 先冻结确切读取授权，验证整批活动材料后才允许受管模式取得同代网络提供器。
			var bound *nasecret.ProviderFragment
			if resolver.managedProviders != nil {
				if !secretReferenceText(reference.Provider, 64) || !secretASCIIName(reference.Provider) || !secretReferenceText(reference.Key, 512) {
					return nil, ErrConfigSecretInvalid
				}
			} else {
				bound, err = options.Providers.Bind(reference.Provider, reference.Key)
				if err != nil {
					return nil, err
				}
			}
			resolver.providers[frozen] = bound
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return resolver, nil
}

// Resolve 业务作用：在固定来源权限下准备活动材料，并交付代号一致的脱敏配置和独立材料快照。
// 参数说明：
// - ctx：整批门禁、投影、材料读取与交付前的取消和期限，不能抢占已经开始的Read、Close、adapter调用、日志或解码。
// - generation：宿主分配的正代号，跨候选递增与真正发布仍由宿主负责。
// - declarations：由ParseSecretDeclarations绑定同一完整候选的计划，不重新求值表达式。
// 返回：全部成功才同时交付两份同代快照；失败或异常清除本次私有材料，不改变已有快照、不发布Store、不清除原候选字符串。
func (r *ConfigSecretResolver) Resolve(ctx context.Context, generation uint64, declarations *SecretDeclarations) (config *ConfigSnapshot, secrets *nasecret.SecretSnapshot, err error) {
	var owned *nasecret.SecretSnapshot
	normal, delivered := false, false
	defer func() {
		// 清除未交付材料先于失败观测；日志异常同样不能留下已准备但无人接管的快照。
		defer func() {
			if !delivered && owned != nil {
				owned.Destroy()
			}
		}()
		if !normal || err != nil {
			if owned != nil {
				owned.Destroy()
			}
			config, secrets = nil, nil
		}
		observeConfigSecret(1, normal && err == nil, err)
		delivered = normal && err == nil
	}()
	if ctx == nil || generation == 0 || r == nil || r.bytes <= 0 || declarations == nil || declarations.source == nil {
		normal = true
		return nil, nil, ErrConfigSecretInvalid
	}
	if err := ctx.Err(); err != nil {
		normal = true
		return nil, nil, err
	}
	specs, err := r.authorizeConfigSecrets(ctx, declarations)
	if err != nil {
		normal = true
		return nil, nil, err
	}
	// 外部材料共用整代总期限；超时会阻止后续来源和交付，但仍等待已经进入的adapter真实返回。
	ctx, cancel := configSecretProviderContext(ctx, specs)
	if cancel != nil {
		defer cancel()
	}
	projection, err := declarations.Redact(ctx)
	if err != nil {
		normal = true
		return nil, nil, err
	}
	if r.managedProviders == nil {
		owned, err = r.prepareConfigSecrets(ctx, generation, declarations, specs)
	} else {
		owned, err = r.prepareManagedConfigSecrets(ctx, generation, declarations, specs)
	}
	if err != nil {
		normal = true
		return nil, nil, err
	}
	config, err = NewConfigSnapshot(generation, projection)
	if err != nil {
		normal = true
		return nil, nil, err
	}
	config, err = config.WithSecrets(owned)
	if err != nil {
		normal = true
		return nil, nil, err
	}
	if err := ctx.Err(); err != nil {
		normal = true
		return nil, nil, err
	}
	normal = true
	return config, owned, nil
}

// authorizeConfigSecrets 业务作用：在任何材料读取之前整批复核活动身份、确切来源权限和声明容量预约。
// 参数说明：
// - ctx：逐活动声明和分片门禁的取消与期限。
// - declarations：已经完整解析的候选计划，私有规格按ID排序。
// 返回：按固定活动ID排序的规格引用；缺失、未授权来源或容量超额时尚未读取任何材料位置。
func (r *ConfigSecretResolver) authorizeConfigSecrets(ctx context.Context, declarations *SecretDeclarations) ([]secretDeclaration, error) {
	selected := make([]secretDeclaration, 0, len(r.ids))
	remaining := r.bytes
	for _, id := range r.ids {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		index := sort.Search(len(declarations.specs), func(index int) bool {
			return declarations.specs[index].options.ID >= id
		})
		if index == len(declarations.specs) || declarations.specs[index].options.ID != id {
			return nil, ErrConfigSecretMissing
		}
		spec := declarations.specs[index]
		if spec.options.MaxBytes > remaining {
			return nil, ErrConfigSecretCapacity
		}
		remaining -= spec.options.MaxBytes
		var files []string
		for _, fragment := range spec.fragments {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			// 各来源独立授予确切身份，不能借同名配置路径、环境名称或文件路径跨越权限边界。
			allowed := false
			switch fragment.kind {
			case "config_path":
				_, allowed = r.allowed[fragment.reference]
			case "env":
				_, allowed = r.envNames[fragment.reference]
			case "file":
				_, allowed = r.filePaths[fragment.reference]
				files = append(files, fragment.reference)
			case "provider":
				_, allowed = r.providers[ConfigSecretProviderKey{
					Provider: fragment.reference,
					Key:      fragment.key,
				}]
			}
			if !allowed {
				return nil, ErrConfigSecretDenied
			}
		}
		if len(files) > 0 {
			// 平台、根能力和单材料累计路径预算也属于整批门禁，不能读过前面的材料才发现后面的文件计划无效。
			if _, err := nasecret.NewFilePlan(r.fileRoot, spec.options, files, nasecret.ReaderOptions{}); err != nil {
				return nil, err
			}
		}
		selected = append(selected, spec)
	}
	return selected, nil
}

// prepareConfigSecrets 业务作用：在授权后准备混合来源并构造独立材料代，实际来源责任结束与临时容器清除之后才移交快照。
// 参数说明：
// - ctx：逐材料、路径读取、解码与快照构造的取消和期限。
// - generation：外层验证的正代号。
// - declarations：与投影绑定同一不可变原候选的计划。
// - specs：已整批授权且声明上限总和已预约的活动规格。
// 返回：独立快照；任何退出路径都清除临时容器，清除期间异常时还清除尚未移交的快照。
func (r *ConfigSecretResolver) prepareConfigSecrets(ctx context.Context, generation uint64, declarations *SecretDeclarations, specs []secretDeclaration) (result *nasecret.SecretSnapshot, err error) {
	delivered := false
	defer func() {
		if !delivered && result != nil {
			result.Destroy()
		}
	}()
	func() {
		entries := make([]nasecret.SnapshotEntry, 0, len(specs))
		for _, spec := range specs {
			if err = ctx.Err(); err != nil {
				return
			}
			readers := make([]io.Reader, 0, len(spec.fragments))
			sources := make([]nasecret.Source, 0, len(spec.fragments))
			hasExternal := false
			for _, fragment := range spec.fragments {
				if fragment.kind == "file" {
					hasExternal = true
					sources = append(sources, nasecret.Source{File: fragment.reference})
					continue
				}
				if fragment.kind == "provider" {
					hasExternal = true
					sources = append(sources, nasecret.Source{Provider: r.providers[ConfigSecretProviderKey{
						Provider: fragment.reference,
						Key:      fragment.key,
					}]})
					continue
				}
				var text string
				text, err = r.configSecretText(ctx, declarations, fragment)
				if err != nil {
					return
				}
				reader := strings.NewReader(text)
				readers = append(readers, reader)
				sources = append(sources, nasecret.Source{Reader: reader})
			}
			var material *nasecret.SecretBytes
			if hasExternal {
				// 所有来源共用完整编码输入预算，文件关闭及provider缓冲清除完成后才能产生可复制材料。
				material, err = nasecret.DecodeSources(ctx, r.fileRoot, spec.options, sources, nasecret.ReaderOptions{})
			} else {
				material, err = nasecret.DecodeReaders(ctx, spec.options, readers, nasecret.ReaderOptions{})
			}
			if err != nil {
				return
			}
			// 每份私有容器分别登记清除，任一清除日志异常仍会执行其它容器的defer。
			defer material.Destroy()
			entries = append(entries, nasecret.SnapshotEntry{
				ID:       spec.options.ID,
				Material: material,
			})
		}
		result, err = nasecret.NewSnapshot(ctx, generation, entries, nasecret.SnapshotOptions{
			Entries: MaxSecretDeclarations,
			Bytes:   r.bytes,
		})
	}()
	delivered = err == nil && result != nil
	return result, err
}

// configSecretText 业务作用：只从已整批授权的绑定候选或固定环境快照取得原样字符串，不读取当前进程或再次求值。
// 参数说明：
// - ctx：环境读取前后的取消与期限，配置路径读取沿Resolution自身边界。
// - declarations：与投影相同的原候选。
// - fragment：已经按来源类型和确切身份授权的分片。
// 返回：已存在的原样字符串；配置非字符串、来源缺失、非法环境值编码或取消时不交付片段。
func (r *ConfigSecretResolver) configSecretText(ctx context.Context, declarations *SecretDeclarations, fragment secretFragment) (string, error) {
	if fragment.kind == "env" {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		value, found, err := r.environment.Lookup(fragment.reference)
		if err != nil {
			return "", err
		}
		if err := ctx.Err(); err != nil {
			return "", err
		}
		if !found {
			return "", ErrConfigSecretMissing
		}
		return value, nil
	}
	value, found, err := declarations.source.Lookup(ctx, fragment.reference)
	if err != nil {
		return "", err
	}
	text, scalar := value.(string)
	if !found || !scalar {
		return "", ErrConfigSecretMissing
	}
	return text, nil
}

// String 业务作用：阻止默认格式化暴露活动材料身份和来源路径权限。
// 参数说明: 无。
// 返回：固定类型名称，不展开授权目录。
func (r ConfigSecretResolver) String() string {
	return "napp.ConfigSecretResolver"
}

// GoString 业务作用：维持详细格式化中的来源权限信息保护。
// 参数说明: 无。
// 返回：与String相同的固定类型名称。
func (r ConfigSecretResolver) GoString() string {
	return r.String()
}

// LogValue 业务作用：阻止结构化日志遍历准备器中的身份与路径。
// 参数说明: 无。
// 返回：固定类型名称字符串。
func (r ConfigSecretResolver) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
