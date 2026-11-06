package napp

import (
	"context"
	"crypto/x509"
	"errors"
	"log/slog"
	"os"
	"runtime"
	"sort"
	"strings"
	"time"

	"nasa/naml"
	"nasa/nasecret"
)

var (
	// ErrSecretProviderInvalid 表示宿主启动策略、选择集合或引导凭据不合法。
	ErrSecretProviderInvalid = errors.New("napp: invalid secret provider bootstrap")
	// ErrSecretProviderDenied 表示候选未命中宿主授权的完整目标与凭据来源组合。
	ErrSecretProviderDenied = errors.New("napp: secret provider bootstrap access denied")
	// ErrSecretProviderCapacity 表示启动元数据、token或集合真实在途数超过上限。
	ErrSecretProviderCapacity = errors.New("napp: secret provider capacity exceeded")
	// ErrSecretProviderClosed 表示集合已停止准入，先前取得的绑定同样不能再开始读取。
	ErrSecretProviderClosed = errors.New("napp: secret provider set closed")
	// ErrSecretProviderClose 表示集合退役或其终态观测未正常完成，可再次等待但不会重新开放准入。
	ErrSecretProviderClose = errors.New("napp: secret provider set close failed")
)

// SecretProviderAccess 是宿主明确允许的完整启动组合，不能通过不同条目拼接目标与token权限。
type SecretProviderAccess struct {
	// Name 是1至64字节ASCII字母数字-_.的确切注册名，同名条目不允许重复。
	Name string `json:"-"`
	// Endpoint 是最多4096字节的确切目标原文；构造adapter时仍须通过HTTPS或回环HTTP门禁。
	Endpoint string `json:"-"`
	// Mount 是1至128字节安全ASCII段，不允许点或双点。
	Mount string `json:"-"`
	// TokenEnv 与TokenFile恰有一个非空，环境名称最多255字节，不授予其它材料的env读取权。
	TokenEnv string `json:"-"`
	// TokenFile 是借入FileRoot内最多4096字节的规范相对路径，不按目录前缀授权。
	TokenFile string `json:"-"`
}

// SecretProviderOptions 固定独立引导权限与信任，不从候选中取得环境快照、文件根或CA池。
type SecretProviderOptions struct {
	// Access 最多16个完整组合，五个字段的原文字节累计最多64KiB；空列表不授权任何provider。
	Access []SecretProviderAccess
	// Environment 只在存在TokenEnv时保留收窄后的固定快照，不能扩大原回退名单，不捕获进程环境。
	Environment *naml.Environment
	// FileRoot 只在存在TokenFile时借用，宿主须保持句柄直到所有Build调用真正结束。
	FileRoot *os.Root
	// RootCAs 为nil时采用系统根，否则复制独立信任池；调用期间宿主不得并发修改该池。
	RootCAs *x509.CertPool
	// MaxInFlight 为每个已建集合的总读取上限，默认16，显式范围1至256；所有provider共用。
	MaxInFlight int
}

// SecretProviderBuilder 冻结宿主引导权限；Build只在明确选择的声明上读取独立env/file token。
// 它不缓存token、不发送HTTP、不接管文件根，也不自动把注册表授权给材料消费者。
type SecretProviderBuilder struct {
	access      map[string]SecretProviderAccess
	environment *naml.Environment
	fileRoot    *os.Root
	roots       *x509.CertPool
	capacity    int
}

// NewSecretProviderBuilder 业务作用：在接受候选之前冻结提供器目标、独立token来源及集合容量，防止候选自行扩大信任。
// 参数说明：
// - ctx：逐项冻结与交付前的取消和期限，不抢占同步日志。
// - options：宿主显式能力，调用期间保持列表和句柄稳定；构造不读取环境值、文件或网络。
// 返回：完整校验后的不可变装配器；重复、非法或超额条目拒绝，不保留部分权限。
func NewSecretProviderBuilder(ctx context.Context, options SecretProviderOptions) (result *SecretProviderBuilder, err error) {
	defer func() {
		observeSecretProvider(0, result != nil && err == nil, err)
	}()
	if ctx == nil {
		return nil, ErrSecretProviderInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(options.Access) > nasecret.MaxProviders {
		return nil, ErrSecretProviderCapacity
	}
	if options.MaxInFlight == 0 {
		options.MaxInFlight = 16
	}
	if options.MaxInFlight < 1 || options.MaxInFlight > nasecret.MaxVaultInFlight {
		return nil, ErrSecretProviderInvalid
	}
	builder := &SecretProviderBuilder{
		access:   make(map[string]SecretProviderAccess, len(options.Access)),
		capacity: options.MaxInFlight,
	}
	remaining := MaxSecretProviderMetadataBytes
	envs := make(map[string]struct{})
	for _, access := range options.Access {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		for _, text := range []string{access.Name, access.Endpoint, access.Mount, access.TokenEnv, access.TokenFile} {
			if len(text) > remaining {
				return nil, ErrSecretProviderCapacity
			}
			remaining -= len(text)
		}
		if !secretReferenceText(access.Name, 64) || !secretASCIIName(access.Name) || !secretReferenceText(access.Endpoint, 4096) || strings.TrimSpace(access.Endpoint) == "" || !secretReferenceText(access.Mount, 128) || !secretASCIIName(access.Mount) || access.Mount == "." || access.Mount == ".." || (access.TokenEnv == "") == (access.TokenFile == "") {
			return nil, ErrSecretProviderInvalid
		}
		if _, duplicate := builder.access[access.Name]; duplicate {
			return nil, ErrSecretProviderInvalid
		}
		if access.TokenEnv != "" {
			if !validSecretEnvironmentName(access.TokenEnv) || options.Environment == nil {
				return nil, ErrSecretProviderInvalid
			}
			envs[access.TokenEnv] = struct{}{}
		} else {
			if !validSecretFilePath(access.TokenFile) || options.FileRoot == nil {
				return nil, ErrSecretProviderInvalid
			}
			builder.fileRoot = options.FileRoot
		}
		frozen := SecretProviderAccess{
			Name:      strings.Clone(access.Name),
			Endpoint:  strings.Clone(access.Endpoint),
			Mount:     strings.Clone(access.Mount),
			TokenEnv:  strings.Clone(access.TokenEnv),
			TokenFile: strings.Clone(access.TokenFile),
		}
		builder.access[frozen.Name] = frozen
	}
	if len(envs) != 0 {
		names := make([]string, 0, len(envs))
		for name := range envs {
			names = append(names, name)
		}
		sort.Strings(names)
		// 引导名单只能收窄原能力；不因候选或装配器取得了名称就授予读取进程环境的权限。
		builder.environment, err = options.Environment.NarrowFallback(names...)
		if err != nil {
			return nil, err
		}
	}
	if options.RootCAs != nil {
		builder.roots = options.RootCAs.Clone()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return builder, nil
}

type secretProviderBuild struct {
	plan secretProviderDeclaration
	file *nasecret.FilePlan
}

// selectProviders 业务作用：在任何token读取之前完成整批选择、启用、完整授权组合和文件计划门禁。
// 参数说明：
// - ctx：逐项预检的取消与期限。
// - declarations：已经冻结的完整声明，零值不是有效计划。
// - names：宿主明确需要的名称，最多16个，不接受重复；空列表明确构建空集合。
// 返回：按名称排序的独立执行计划；缺失、停用或越权整批拒绝，不提前访问其它合法条目的token。
func (b *SecretProviderBuilder) selectProviders(ctx context.Context, declarations *SecretProviderDeclarations, names []string) ([]secretProviderBuild, error) {
	if ctx == nil || b == nil || b.access == nil || b.capacity < 1 || declarations == nil || declarations.plans == nil {
		return nil, ErrSecretProviderInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(names) > nasecret.MaxProviders {
		return nil, ErrSecretProviderCapacity
	}
	seen := make(map[string]struct{}, len(names))
	selected := make([]secretProviderBuild, 0, len(names))
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !secretReferenceText(name, 64) || !secretASCIIName(name) {
			return nil, ErrSecretProviderInvalid
		}
		if _, duplicate := seen[name]; duplicate {
			return nil, ErrSecretProviderInvalid
		}
		seen[name] = struct{}{}
		index := sort.Search(len(declarations.plans), func(index int) bool {
			return declarations.plans[index].name >= name
		})
		if index == len(declarations.plans) || declarations.plans[index].name != name || !declarations.plans[index].enabled {
			return nil, ErrSecretProviderDenied
		}
		plan := declarations.plans[index]
		access, allowed := b.access[name]
		// 不能把一个条目的目标与另一个条目的凭据来源拼接；精确原文比对先于任何环境Lookup或文件Open。
		if !allowed || plan.endpoint != access.Endpoint || plan.mount != access.Mount || plan.token.kind == "env" && plan.token.reference != access.TokenEnv || plan.token.kind == "file" && plan.token.reference != access.TokenFile || plan.token.kind != "env" && plan.token.kind != "file" {
			return nil, ErrSecretProviderDenied
		}
		entry := secretProviderBuild{plan: plan}
		if plan.token.kind == "file" {
			var err error
			entry.file, err = nasecret.NewFilePlan(b.fileRoot, bootstrapTokenOptions(), []string{plan.token.reference}, nasecret.ReaderOptions{})
			if err != nil {
				return nil, err
			}
		}
		selected = append(selected, entry)
	}
	sort.Slice(selected, func(i, j int) bool {
		return selected[i].plan.name < selected[j].plan.name
	})
	return selected, nil
}

// Build 业务作用：从独立env/file信任根装配明确选中的Vault/OpenBao提供器，并交付一个统一退役的拥有者。
// 参数说明：
// - ctx：整批本地引导预算；已开始读取、真实Close、清除与日志必须结束，不通过后台逃逸取消。
// - declarations：不可变完整声明，候选只可选择已授权组合内的有效期限和响应上限。
// - names：最多16个确切活动名称；未选中条目不读取token，空列表交付显式空集合。
// 返回：完整集合才交付，构造不发送HTTP；失败或异常关闭已创建adapter并清除临时token，不接管借入文件根。
func (b *SecretProviderBuilder) Build(ctx context.Context, declarations *SecretProviderDeclarations, names []string) (result *SecretProviderSet, err error) {
	state := &secretProviderSetState{done: make(chan struct{})}
	delivered := false
	defer func() {
		cleaned := false
		cleanup := func() {
			if !cleaned {
				cleaned = true
				state.closeProviders(context.Background())
			}
		}
		defer func() {
			if !delivered {
				// 未交付的集合没有外部使用者，失败清理仍经过同一个永久撤权和真实关闭入口。
				cleanup()
			}
		}()
		if result == nil || err != nil {
			// 失败已经确定时先完成自有token退役，避免失败摘要的同步输出延长未交付凭据存活期。
			cleanup()
		}
		observeSecretProvider(1, result != nil && err == nil, err)
		delivered = result != nil && err == nil
	}()
	selected, err := b.selectProviders(ctx, declarations, names)
	if err != nil {
		return nil, err
	}
	state.capacity = b.capacity
	providers := make(map[string]nasecret.Provider, len(selected))
	for _, entry := range selected {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := b.buildProvider(ctx, entry, state, providers); err != nil {
			return nil, err
		}
	}
	state.registry, err = nasecret.NewProviderRegistry(providers)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &SecretProviderSet{state: state}, nil
}

// buildProvider 业务作用：将一个临时bootstrap token转换为集合拥有的adapter副本，任何日志异常都不能留下未登记的资源。
// 参数说明：
// - ctx：整批本地准备的共同预算。
// - entry：已经授权且完成文件元数据预检的声明。
// - state：尚未交付的集合，立即接管每个创建成功的adapter。
// - providers：构建中的私有注册表，只登记带集合准入门禁的包装器。
// 返回：临时token真实销毁后完成；失败不交付部分集合，外层承担已经登记的adapter退役。
func (b *SecretProviderBuilder) buildProvider(ctx context.Context, entry secretProviderBuild, state *secretProviderSetState, providers map[string]nasecret.Provider) error {
	token, err := b.bootstrapToken(ctx, entry)
	if err != nil {
		return err
	}
	defer token.Destroy()
	adapter, err := nasecret.NewVaultKV2Provider(ctx, entry.plan.endpoint, entry.plan.mount, token, nasecret.VaultOptions{
		Timeout:          time.Duration(entry.plan.timeout) * time.Millisecond,
		MaxResponseBytes: int(entry.plan.maximum),
		MaxInFlight:      b.capacity,
		RootCAs:          b.roots,
	})
	if err != nil {
		return err
	}
	// 在临时token销毁日志之前登记清理责任；销毁日志异常时外层仍能关闭已复制token的adapter。
	state.owned = append(state.owned, adapter)
	providers[entry.plan.name] = &ownedSecretProvider{
		state:   state,
		adapter: adapter,
	}
	return nil
}

// bootstrapTokenOptions 业务作用：为所有本地引导来源固定原样字节和8192字节硬上限，不让候选选择解码方式。
// 参数说明: 无。
// 返回：无真实身份信息的固定解码参数。
func bootstrapTokenOptions() nasecret.DecodeOptions {
	return nasecret.DecodeOptions{
		ID:       "bootstrap-token",
		Encoding: nasecret.Raw,
		MaxBytes: nasecret.MaxVaultTokenBytes,
	}
}

// bootstrapToken 业务作用：只从已授权的固定环境或根内文件取得独立引导凭据，不解析其中的表达式。
// 参数说明：
// - ctx：实际读取前后的取消与期限；文件入口承担真实关闭。
// - entry：整批预检后的一份明确env/file计划。
// 返回：调用方拥有的有限SecretBytes；环境缺失、超限或读取失败不交付，临时字节覆盖后释放。
func (b *SecretProviderBuilder) bootstrapToken(ctx context.Context, entry secretProviderBuild) (*nasecret.SecretBytes, error) {
	if entry.file != nil {
		return entry.file.Load(ctx)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	value, found, err := b.environment.Lookup(entry.plan.token.reference)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !found {
		return nil, ErrSecretProviderInvalid
	}
	if len(value) > nasecret.MaxVaultTokenBytes {
		return nil, ErrSecretProviderCapacity
	}
	body := []byte(value)
	defer clearProviderBytes(body)
	return nasecret.DecodeFragments(ctx, bootstrapTokenOptions(), [][]byte{body})
}

// clearProviderBytes 业务作用：覆盖本层仍独占的临时或未交付缓冲，包括完整容量尾部。
// 参数说明：
// - body：完整容量均归本调用所有的缓冲，不能传入宿主共享存储。
// 返回：尽力缩短明文存活期，不承诺清除环境字符串、标准库或运行时的其它副本。
func clearProviderBytes(body []byte) {
	clear(body[:cap(body)])
	runtime.KeepAlive(body)
}

// String 业务作用：阻止宿主授权目标与token定位符进入默认格式化。
// 参数说明: 无。
// 返回：固定类型名称。
func (a SecretProviderAccess) String() string {
	return "napp.SecretProviderAccess"
}

// GoString 业务作用：保持详细格式化中的引导权限保护。
// 参数说明: 无。
// 返回：固定类型名称。
func (a SecretProviderAccess) GoString() string {
	return a.String()
}

// LogValue 业务作用：阻止结构化日志展开目标和凭据来源。
// 参数说明: 无。
// 返回：固定类型文本。
func (a SecretProviderAccess) LogValue() slog.Value {
	return slog.StringValue(a.String())
}

// String 业务作用：隐藏装配器内部的信任配置和授权引用。
// 参数说明: 无。
// 返回：固定类型名称。
func (b SecretProviderBuilder) String() string {
	return "napp.SecretProviderBuilder"
}

// GoString 业务作用：保持详细格式化中的装配权限保护。
// 参数说明: 无。
// 返回：固定类型名称。
func (b SecretProviderBuilder) GoString() string {
	return b.String()
}

// LogValue 业务作用：阻止日志递归遍历环境与文件根能力。
// 参数说明: 无。
// 返回：固定类型文本。
func (b SecretProviderBuilder) LogValue() slog.Value {
	return slog.StringValue(b.String())
}
