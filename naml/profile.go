package naml

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"unicode"
	"unicode/utf8"

	"nasa/nalog"
)

// ProfileMode 明确区分环境选择、关闭和显式名称；空值等同 ProfileEnvironment。
type ProfileMode string

const (
	ProfileEnvironment ProfileMode = "environment"
	ProfileDisabled    ProfileMode = "disabled"
	ProfileNamed       ProfileMode = "named"
)

// ProfileOptions 是启动时的受信选择，不从配置正文提高文件访问权限。
type ProfileOptions struct {
	Mode ProfileMode
	// Name 仅在 ProfileNamed 使用，裁剪首尾空白后为空表示关闭。
	Name string
	// EnvironmentName 仅在环境模式使用，空值为 APP_PROFILE，查询服从环境回退白名单。
	EnvironmentName string
	// Pattern 在选择非空时必填，必须包含且只包含一个 {profile}，相对于受信 root。
	Pattern string
	// Optional 允许已选择 profile 的全部候选缺失，仍拒绝多个候选或任何取得失败。
	Optional bool
}

// ProfileLoadOptions 固定必需主文件、单个 profile 选择以及单份与累计限额。
type ProfileLoadOptions struct {
	Base    FileInput
	Profile ProfileOptions
	Load    SourceLoadOptions
}

// ProfileLoader 冻结环境选择及全部可能的文件路径，每轮只允许一个活动 profile 来源。
// 使用后不可复制；可并发加载独立候选，不自动覆盖环境、求值或发布运行态。
type ProfileLoader struct {
	batch    *FileBatchLoader
	selected string
	optional bool
	id       uint64
	faults   [len(configErrorKinds) + 3]nalog.EventGate
}

var profileConfigFault nalog.EventGate

// NewProfileLoader 业务作用：在来源访问前固定主文件和单个 profile 的全部受信候选。
// 参数说明：
// - root：宿主借出的目录能力，全部加载和复验结束后由宿主关闭。
// - environment：固定环境快照，nil 为空环境，不捕获当前进程环境。
// - options：必需主文件、选择策略、模板及预算，Base.Optional 必须为 false。
// 返回：复制冻结后的加载器；无效选择、路径、格式、权限或预算拒绝，不打开配置文件。
func NewProfileLoader(root *os.Root, environment *Environment, options ProfileLoadOptions) (loader *ProfileLoader, err error) {
	defer func() {
		if err != nil {
			if decision := profileConfigFault.Failure(); decision.Emit {
				_, reason, level := classifyFailure(err)
				configLogger.Log(context.Background(), level, "configuration profile plan rejected", "operation", "profile_config", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
	}()
	if options.Base.Optional {
		return nil, &ConfigError{kind: Invalid}
	}
	selected, err := selectProfile(environment, options.Profile)
	if err != nil {
		return nil, err
	}
	plan, err := profileFiles(options.Base, selected, options.Profile.Pattern)
	if err != nil {
		return nil, err
	}
	batch, err := NewFileBatchLoader(root, plan, options.Load)
	if err != nil {
		return nil, err
	}
	loader = &ProfileLoader{
		batch:    batch,
		selected: selected,
		optional: options.Profile.Optional,
		id:       configSequence.Add(1),
	}
	if decision := profileConfigFault.Recovery(); decision.Emit {
		configLogger.Info("configuration profile plan observed valid", "operation", "profile_config", "owner_id", loader.id, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	configLogger.Info("configuration profile plan prepared", "operation", "profile_prepare", "owner_id", loader.id, "batch_owner_id", batch.id, "selected", selected != "", "candidates", len(plan)-1)
	return loader, nil
}

// selectProfile 业务作用：从受信显式策略或固定环境权限选择一个不可注入路径的名称。
// 参数说明：
// - environment：固定快照，不查询当前进程环境。
// - options：明确模式、原样环境键和显式名称。
// 返回：裁剪空白后的独立名称；关闭、未命中或空值返回空串，非法名称和未授权查询拒绝。
func selectProfile(environment *Environment, options ProfileOptions) (string, error) {
	var value string
	switch options.Mode {
	case ProfileDisabled:
		return "", nil
	case ProfileNamed:
		value = options.Name
	case "", ProfileEnvironment:
		name := options.EnvironmentName
		if name == "" {
			name = "APP_PROFILE"
		}
		if len(name) > 4096 {
			return "", &ConfigError{kind: Limit}
		}
		if !utf8.ValidString(name) {
			return "", &ConfigError{kind: Encoding}
		}
		if strings.ContainsFunc(name, unicode.IsControl) {
			return "", &ConfigError{kind: Invalid}
		}
		// 环境选择与占位符共用明确查询权限；未命中不能绕过白名单拒绝。
		var err error
		value, _, err = environment.lookup(name)
		if err != nil {
			return "", err
		}
	default:
		return "", &ConfigError{kind: Invalid}
	}
	if len(value) > 4096 {
		return "", &ConfigError{kind: Limit}
	}
	if !utf8.ValidString(value) {
		return "", &ConfigError{kind: Encoding}
	}
	value = strings.TrimSpace(value)
	if len(value) > 128 || strings.ContainsAny(value, "/\\") || strings.Contains(value, "..") || strings.ContainsFunc(value, unicode.IsControl) {
		return "", &ConfigError{kind: Invalid}
	}
	return strings.Clone(value), nil
}

// profileFiles 业务作用：将单个已校验名称替换为有限候选集合，随后交给文件计划统一约束。
// 参数说明：
// - base：明确格式的必需主文件。
// - selected：已校验且冻结的名称，空串表示只使用主文件。
// - pattern：宿主路径模板，非空选择时必须恰有一个 {profile}。
// 返回：主文件在前，profile 候选在后的完整计划；非法模板或不支持的后缀在读取前拒绝。
func profileFiles(base FileInput, selected, pattern string) ([]FileInput, error) {
	if err := checkFileInput(base); err != nil {
		return nil, err
	}
	plan := []FileInput{base}
	if selected == "" {
		return plan, nil
	}
	if len(pattern) > 4096 {
		return nil, &ConfigError{kind: Limit}
	}
	if !utf8.ValidString(pattern) {
		return nil, &ConfigError{kind: Encoding}
	}
	if strings.Count(pattern, "{profile}") != 1 {
		return nil, &ConfigError{kind: Invalid}
	}
	if len(pattern)-len("{profile}")+len(selected) > 4096 {
		return nil, &ConfigError{kind: Limit}
	}
	path := strings.Replace(pattern, "{profile}", selected, 1)
	paths := []string{path}
	if filepath.Ext(path) == "" {
		for _, extension := range []string{"toml", "json", "yaml", "yml"} {
			paths = append(paths, path+"."+extension)
		}
	}
	for _, path := range paths {
		format, err := profileFormat(path)
		if err != nil {
			return nil, err
		}
		source := FileInput{
			Path:     path,
			Format:   format,
			Optional: true,
		}
		if err := checkFileInput(source); err != nil {
			return nil, err
		}
		plan = append(plan, source)
	}
	return plan, nil
}

// profileFormat 业务作用：为受信 profile 文件路径确定唯一解码器，不根据正文试探格式。
// 参数说明：
// - path：模板产生的有限路径。
// 返回：无后缀为 YAML；yaml/yml/json/toml 后缀裁剪空白并忽略大小写，其余返回 Unsupported。
func profileFormat(path string) (SourceFormat, error) {
	extension := filepath.Ext(path)
	if extension == "" {
		return YAMLSource, nil
	}
	switch strings.ToLower(strings.TrimSpace(extension[1:])) {
	case "yaml", "yml":
		return YAMLSource, nil
	case "json":
		return JSONSource, nil
	case "toml":
		return TOMLSource, nil
	default:
		return "", &ConfigError{kind: Unsupported}
	}
}

// Load 业务作用：在完整文件装配后裁决活动 profile 的存在性与唯一性，拒绝含糊优先级。
// 参数说明：
// - ctx：读取、解析、合并及最终裁决边界的取消与期限。
// 返回：主文件加至多一个 profile 的完整候选；严格缺失、多个候选或任何来源失败均不交付结果。
func (l *ProfileLoader) Load(ctx context.Context) (result *FileBatch, err error) {
	if l == nil || l.batch == nil {
		return nil, &ConfigError{kind: Invalid}
	}
	defer func() {
		l.observeProfile(result, err)
	}()
	candidate, err := l.batch.Load(ctx)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	count := candidate.document.report.Sources - 1
	// 多个 profile 会造成选择含糊，即使正文相同也不能静默挑选或叠加。
	if count > 1 {
		return nil, &ConfigError{kind: Duplicate}
	}
	if l.selected != "" && count == 0 && !l.optional {
		return nil, &ConfigError{kind: Missing}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return candidate, nil
}

// Revalidate 业务作用：复验成功候选的主文件、活动 profile 与全部未命中候选，防止忽略新增歧义。
// 参数说明：
// - ctx：本轮读取与元数据观察的取消和期限。
// - candidate：本加载器交付的成功候选。
// 返回：全部原始观察仍一致时成功，任何变化或错误拒绝，不切换 profile 或发布配置。
func (l *ProfileLoader) Revalidate(ctx context.Context, candidate *FileBatch) error {
	if l == nil || l.batch == nil {
		return &ConfigError{kind: Invalid}
	}
	return l.batch.Revalidate(ctx, candidate)
}

// SelectedProfile 业务作用：向有权调用者提供启动时实际选择的名称，不再次查询环境。
// 参数说明: 无。
// 返回：固定名称或表示关闭的空串；可能含环境信息，不自动记录为日志或标签。
func (l *ProfileLoader) SelectedProfile() string {
	if l == nil {
		return ""
	}
	return l.selected
}

// observeProfile 业务作用：将完整 profile 裁决与底层文件成功分开观察，避免含糊候选被报告为完成。
// 参数说明：
// - result：真实完成的主文件与活动 profile 候选。
// - err：正常返回的脱敏错误；无结果且无错误表示异常退出。
// 返回：固定完成、拒绝和恢复事件，不输出选择名称或模板；日志结束前调用仍保留责任。
func (l *ProfileLoader) observeProfile(result *FileBatch, err error) {
	if result == nil {
		index, reason, level := len(configErrorKinds)+2, "abnormal_exit", slog.LevelError
		if err != nil {
			index, reason, level = classifyFailure(err)
		}
		if decision := l.faults[index].Failure(); decision.Emit {
			configLogger.Log(context.Background(), level, "configuration profile rejected", "operation", "profile_load_reject", "owner_id", l.id, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range l.faults {
		if decision := l.faults[index].Recovery(); decision.Emit {
			configLogger.Info("configuration profile observed valid", "operation", "profile_load_recovered", "owner_id", l.id, "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	configLogger.Info("configuration profile completed", "operation", "profile_load_complete", "owner_id", l.id, "profile_present", result.document.report.Sources == 2)
}

// String 业务作用：阻止默认格式化展开 profile 选择和文件权限计划。
// 参数说明: 无。
// 返回：固定类型标识。
func (l *ProfileLoader) String() string {
	return "naml.ProfileLoader{}"
}

// GoString 业务作用：使详细格式化保持 profile 材料脱敏。
// 参数说明: 无。
// 返回：固定类型标识。
func (l *ProfileLoader) GoString() string {
	return l.String()
}

// LogValue 业务作用：避免结构化日志自动展开 profile 名称或内部文件计划。
// 参数说明: 无。
// 返回：固定类型标识。
func (l *ProfileLoader) LogValue() slog.Value {
	return slog.StringValue(l.String())
}
