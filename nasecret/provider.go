package nasecret

import (
	"context"
	"log/slog"
	"reflect"
	"strings"
	"unicode"
	"unicode/utf8"
)

// MaxProviders 是一份固定注册表允许保留的adapter数量。
const MaxProviders = 16

// Provider 是由宿主预先建立独立信任根的分片来源；注册表只借用，不创建、重试或关闭adapter。
// adapter须支持其允许的并发调用，使用ctx控制自身I/O，并在返回前完成自己的响应读取与关闭责任。
type Provider interface {
	// Read 业务作用：在调用方剩余编码输入预算内取得一个完整分片，并将独占缓冲的所有权移交调用方。
	// 参数说明：
	// - ctx：本次材料准备的取消与期限；取消不允许adapter遗留未结束的后台读取。
	// - key：已绑定的稳定引用原文，不能作为任意目标地址或日志正文使用。
	// - maximum：完整材料剩余的编码字节数，范围0至32MiB；adapter应在分配和读取时执行此上限。
	// 返回：成功交付完整分片，允许空分片；即使同时返回错误，非nil缓冲也移交调用方清除完整capacity，adapter不得保留或复用它。
	Read(ctx context.Context, key string, maximum int) ([]byte, error)
}

// ProviderRegistry 固定唯一名称到宿主adapter的映射，后续候选不能新增来源或替换已有对象。
// 它不约束adapter内部的额外分配、请求或副本；具体adapter须单独实施网络与存储边界。
type ProviderRegistry struct {
	providers map[string]Provider
}

// ProviderFragment 绑定一个已注册adapter及确切key，只有通过注册表Bind才能得到有效值。
// 绑定不代表材料已读取，不授予替换adapter、扩大key或关闭来源的权限。
type ProviderFragment struct {
	provider Provider
	key      string
}

// NewProviderRegistry 业务作用：在读取任何材料之前冻结有界adapter集合，防止候选改变外部来源能力。
// 参数说明：
// - providers：最多16个唯一名称的adapter，名称为1至64字节ASCII字母数字-_.；调用期间保持映射稳定，nil接口和typed nil拒绝。
// 返回：独立映射，空集合合法；非法名称、nil来源或超额整批拒绝，不调用adapter，也不捕获环境、打开文件或网络。
func NewProviderRegistry(providers map[string]Provider) (result *ProviderRegistry, err error) {
	defer func() {
		observeSecretProvider(0, result != nil && err == nil, err)
	}()
	if len(providers) > MaxProviders {
		return nil, secretError("", ProviderLimit)
	}
	frozen := make(map[string]Provider, len(providers))
	for name, provider := range providers {
		if !validProviderID(name) || nilProvider(provider) {
			return nil, secretError("", InvalidProvider)
		}
		frozen[strings.Clone(name)] = provider
	}
	return &ProviderRegistry{providers: frozen}, nil
}

// Bind 业务作用：把宿主授权的确切provider名称和key冻结为一份可用于混合解码的来源能力。
// 参数说明：
// - name：固定注册表中的原样名称，不做大小写或路径规范化。
// - key：1至512字节有效UTF-8引用，不含Unicode控制字符；具体协议语法仍由adapter校验。
// 返回：独立绑定，不读取材料；无效引用或未注册来源返回固定错误，不保留任意错误正文。
func (r *ProviderRegistry) Bind(name, key string) (result *ProviderFragment, err error) {
	defer func() {
		observeSecretProvider(1, result != nil && err == nil, err)
	}()
	if !validProviderID(name) || !validProviderKey(key) {
		return nil, secretError("", InvalidReference)
	}
	if r == nil || r.providers[name] == nil {
		return nil, secretError("", MissingProvider)
	}
	return &ProviderFragment{
		provider: r.providers[name],
		key:      strings.Clone(key),
	}, nil
}

// readProviderFragment 业务作用：同步承担一次完整provider读取，检查剩余预算并在任何退出路径清除已移交的原始分片。
// 参数说明：
// - ctx：进入adapter之前和实际返回之后复核的取消与期限，不抢占adapter或日志。
// - source：已整批验证并冻结的adapter与key，不从正文查找其它来源。
// - id：完整材料身份，只用于显式错误关联。
// - limit：完整材料编码输入预算，已包含此前分片消耗。
// - maxCalls：全部来源共用的Read调用额度，adapter内部操作不在此计数。
// - body：本次解码独占的拼接前缀，外层入口承担最终清除。
// - calls：全部来源实际Read次数，在调用adapter之前递增。
// 返回：完整分片在预算内且成功复制后才完成；失败不交付分片，原始错误不向外传播，panic/Goexit保持原控制流。
func readProviderFragment(ctx context.Context, source *ProviderFragment, id string, limit, maxCalls int, body *[]byte, calls *int) (err error) {
	var value []byte
	normal := false
	defer func() {
		// 来源已移交的完整分配先清除，终态日志阻塞或异常不能延长原始分片的可见期。
		erase(value)
		if !normal {
			observeSecretProvider(2, false, nil)
			return
		}
		observeSecretProvider(2, err == nil, err)
	}()
	if err := ctx.Err(); err != nil {
		normal = true
		return err
	}
	if *calls >= maxCalls {
		normal = true
		return secretError(id, ReadLimit)
	}
	remaining := limit - len(*body)
	*calls += 1
	value, err = source.provider.Read(ctx, source.key, remaining)
	if canceled := ctx.Err(); canceled != nil {
		normal = true
		return canceled
	}
	if err != nil {
		normal = true
		return secretError(id, ProviderFailed)
	}
	// adapter仍是不受内存分配器约束的宿主代码；框架在复制前再次检查长度，超额不进入私有拼接存储。
	if len(value) > remaining {
		normal = true
		return secretError(id, InputTooLarge)
	}
	*body = appendSecretBytes(*body, value, limit)
	normal = true
	return nil
}

// validProviderID 业务作用：限定固定来源名称的封闭字符集，避免候选把名称当作路径或网络目标。
// 参数说明：
// - name：注册或绑定时的原始来源名称。
// 返回：1至64字节且只含ASCII字母数字-_.时成立。
func validProviderID(name string) bool {
	if len(name) == 0 || len(name) > 64 {
		return false
	}
	for _, value := range []byte(name) {
		if value >= 'a' && value <= 'z' || value >= 'A' && value <= 'Z' || value >= '0' && value <= '9' || value == '-' || value == '_' || value == '.' {
			continue
		}
		return false
	}
	return true
}

// validProviderKey 业务作用：在外部读取前约束引用元数据，不解码、规范化或扩大adapter访问范围。
// 参数说明：
// - key：宿主给定的原样稳定引用。
// 返回：1至512字节有效UTF-8且无控制字符时成立。
func validProviderKey(key string) bool {
	return len(key) > 0 && len(key) <= 512 && utf8.ValidString(key) && strings.IndexFunc(key, unicode.IsControl) < 0
}

// nilProvider 业务作用：在任何外部调用前拒绝接口内部的nil来源，避免部分材料消费后才出现空对象。
// 参数说明：
// - provider：宿主提供的来源接口。
// 返回：接口本身为nil或可为nil的实际引用为空时成立，不执行来源方法。
func nilProvider(provider Provider) bool {
	if provider == nil {
		return true
	}
	value := reflect.ValueOf(provider)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return value.IsNil()
	default:
		return false
	}
}

// String 业务作用：阻止默认格式化展开注册名称和adapter内部凭据。
// 参数说明: 无。
// 返回：固定类型名称。
func (r ProviderRegistry) String() string {
	return "nasecret.ProviderRegistry"
}

// GoString 业务作用：保持详细格式化中的注册来源保护。
// 参数说明: 无。
// 返回：固定类型名称。
func (r ProviderRegistry) GoString() string {
	return r.String()
}

// LogValue 业务作用：阻止结构化日志遍历注册表中的adapter和引用名称。
// 参数说明: 无。
// 返回：固定类型名称字符串。
func (r ProviderRegistry) LogValue() slog.Value {
	return slog.StringValue(r.String())
}

// String 业务作用：阻止默认格式化展开绑定key和adapter内部凭据。
// 参数说明: 无。
// 返回：固定类型名称。
func (p ProviderFragment) String() string {
	return "nasecret.ProviderFragment"
}

// GoString 业务作用：保持详细格式化中的分片来源保护。
// 参数说明: 无。
// 返回：固定类型名称。
func (p ProviderFragment) GoString() string {
	return p.String()
}

// LogValue 业务作用：阻止结构化日志展开已绑定的来源key或adapter。
// 参数说明: 无。
// 返回：固定类型名称字符串。
func (p ProviderFragment) LogValue() slog.Value {
	return slog.StringValue(p.String())
}
