package napp

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sort"
	"strings"

	"nasa/nasecret"
)

var (
	// ErrConfigSecretInvalid 表示宿主策略、代号或输入计划无效，不开始材料准备。
	ErrConfigSecretInvalid = errors.New("napp: invalid configuration secret plan")
	// ErrConfigSecretDenied 表示活动声明引用了未授权路径或非配置来源，整批不读取材料。
	ErrConfigSecretDenied = errors.New("napp: configuration secret access denied")
	// ErrConfigSecretMissing 表示选中的声明缺失，或其授权路径不是已存在的字符串。
	ErrConfigSecretMissing = errors.New("napp: configuration secret input missing")
	// ErrConfigSecretCapacity 表示宿主元数据或活动声明的累计解码上限超过固定预算。
	ErrConfigSecretCapacity = errors.New("napp: configuration secret capacity exceeded")
)

// ConfigSecretOptions 由宿主指定活动身份与确切路径权限，候选正文不能扩大这些权限。
type ConfigSecretOptions struct {
	// IDs 是最多256个明确活动的材料ID；空列表表示不准备材料，不隐式选择全部声明。
	IDs []string
	// Paths 是最多8192个允许读取的确切config_path，不提供前缀匹配；与IDs原文累计最多1MiB。
	Paths []string
	// Bytes 为0时采用16MiB，显式范围1至64MiB；按活动声明的max_bytes总和预约，不按实际短值绕过。
	Bytes int
}

// ConfigSecretResolver 冻结配置内材料的活动身份、路径权限和预算，可用于多个候选且不持有应用发布权。
// 不读取env、file或provider；取消不把正在进行的同步读取、解码、清除或日志责任转给后台。
type ConfigSecretResolver struct {
	ids     []string
	allowed map[string]struct{}
	bytes   int
}

// NewConfigSecretResolver 业务作用：在接收候选之前固定活动材料及确切配置路径权限，防止热更声明扩大访问范围。
// 参数说明：
// - ctx：逐身份、逐路径冻结及交付前的取消与期限。
// - options：宿主提供的完整策略，调用期间保持切片稳定；零Bytes采用16MiB，空IDs明确选择空集合。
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
	if len(options.IDs) > MaxSecretDeclarations || len(options.Paths) > 8192 {
		return nil, ErrConfigSecretCapacity
	}
	remaining := MaxSecretMetadataBytes
	for _, list := range [][]string{options.IDs, options.Paths} {
		for _, text := range list {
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
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return resolver, nil
}

// Resolve 业务作用：在固定权限下准备活动配置材料，并交付代号一致的脱敏配置和独立材料快照。
// 参数说明：
// - ctx：整批门禁、投影、材料读取与交付前的取消和期限，不能抢占同步日志或解码。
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
	projection, err := declarations.Redact(ctx)
	if err != nil {
		normal = true
		return nil, nil, err
	}
	owned, err = r.prepareConfigSecrets(ctx, generation, declarations, specs)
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
		for _, fragment := range spec.fragments {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			// 候选只能请求已经冻结的确切路径；非配置来源不能借同名标识获得任何外部权限。
			if _, allowed := r.allowed[fragment.reference]; fragment.kind != "config_path" || !allowed {
				return nil, ErrConfigSecretDenied
			}
		}
		selected = append(selected, spec)
	}
	return selected, nil
}

// prepareConfigSecrets 业务作用：在授权后读取字符串分片并构造独立材料代，临时容器真实清除之后才移交快照。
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
			for _, fragment := range spec.fragments {
				var value any
				var found bool
				value, found, err = declarations.source.Lookup(ctx, fragment.reference)
				if err != nil {
					return
				}
				text, scalar := value.(string)
				if !found || !scalar {
					err = ErrConfigSecretMissing
					return
				}
				readers = append(readers, strings.NewReader(text))
			}
			var material *nasecret.SecretBytes
			material, err = nasecret.DecodeReaders(ctx, spec.options, readers, nasecret.ReaderOptions{})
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
