package namapper_core

import (
	"errors"
	"strings"
	"unicode/utf8"
)

const MaxMapperMethods = 1024
const MaxMapperMethodNameBytes = 256
const MaxMapperMethodLeafBytes = 64
const MaxMapperNameBytes = 192
const MaxMapperCatalogSQLBytes = 16 << 20

var ErrMapperMethodInvalid = errors.New("namapper: invalid method declaration")
var ErrMapperMethodCapacity = errors.New("namapper: method catalog capacity exceeded")
var ErrMapperMethodUnknown = errors.New("namapper: method absent from frozen catalog")

type MapperMethodConfig struct {
	Method      string
	Mapper      string
	Driver      string
	Datasource  string
	Operation   string
	TxMode      string
	SQLTemplate string
}

type MapperMethodCatalog struct {
	state *mapperMethodCatalogState
}

type mapperMethodCatalogState struct {
	methods []MapperMethodConfig
	byName  map[string]int
}

type MapperMethod struct {
	catalog *mapperMethodCatalogState
	index   int
}

// NewMapperMethodCatalog 业务作用：一次冻结有界方法身份与数据库声明，供策略匹配及固定观测槽使用，避免从请求动态创建标签。
// 参数说明：
// - methods：启动时受信的方法声明，最多MaxMapperMethods项；调用期间不得修改，顺序决定目录内槽位。
// 返回：独立不可变目录，空声明合法；重复身份、非法领域或材料超限整体拒绝，不连接数据库或安装全局状态。
func NewMapperMethodCatalog(methods []MapperMethodConfig) (*MapperMethodCatalog, error) {
	if len(methods) > MaxMapperMethods {
		return nil, ErrMapperMethodCapacity
	}
	seen := make(map[string]int, len(methods))
	total := 0
	for i, method := range methods {
		if len(method.Method) > MaxMapperMethodNameBytes || len(method.Mapper) > MaxMapperNameBytes || len(method.Datasource) > 128 || len(method.SQLTemplate) > MaxSQLBytes {
			return nil, ErrMapperMethodCapacity
		}
		if !validMapperMethod(method) {
			return nil, ErrMapperMethodInvalid
		}
		// 方法身份必须先有界再参与查找，重复声明不能通过更换来源或SQL覆盖已批准身份。
		if _, exists := seen[method.Method]; exists {
			return nil, ErrMapperMethodInvalid
		}
		total += len(method.SQLTemplate)
		if total > MaxMapperCatalogSQLBytes {
			return nil, ErrMapperMethodCapacity
		}
		seen[method.Method] = i
	}
	// 整批声明与总预算先通过，才冻结文本；失败不会交付半个目录或可用方法句柄。
	frozen := make([]MapperMethodConfig, len(methods))
	byName := make(map[string]int, len(methods))
	for i, method := range methods {
		frozen[i] = MapperMethodConfig{
			Method:      strings.Clone(method.Method),
			Mapper:      strings.Clone(method.Mapper),
			Driver:      strings.Clone(method.Driver),
			Datasource:  strings.Clone(method.Datasource),
			Operation:   strings.Clone(method.Operation),
			TxMode:      strings.Clone(method.TxMode),
			SQLTemplate: strings.Clone(method.SQLTemplate),
		}
		byName[frozen[i].Method] = i
	}
	return &MapperMethodCatalog{state: &mapperMethodCatalogState{
		methods: frozen,
		byName:  byName,
	}}, nil
}

// validMapperMethod 业务作用：限定静态方法归属、数据源名称及有限操作词表，不以任意请求文本扩张观测身份。
// 参数说明：
// - method：已经通过字段长度上限的候选声明。
// 返回：名称、归属与固定词表均合法时true；这里只校验声明，不授予SQL执行或来源借用资格。
func validMapperMethod(method MapperMethodConfig) bool {
	if !mapperCatalogName(method.Mapper, false) || !mapperCatalogName(method.Datasource, true) || !utf8.ValidString(method.SQLTemplate) || strings.IndexByte(method.SQLTemplate, 0) >= 0 {
		return false
	}
	suffix, found := strings.CutPrefix(method.Method, method.Mapper+"::")
	if !found {
		suffix, found = strings.CutPrefix(method.Method, method.Mapper+".")
	}
	if !found || !orderIdentifier(suffix, MaxMapperMethodLeafBytes) {
		return false
	}
	switch method.Driver {
	case "mysql", "postgresql", "sqlite":
	default:
		return false
	}
	switch method.Operation {
	case "query", "stream", "insert", "update", "delete", "execute":
	default:
		return false
	}
	switch method.TxMode {
	case "auto", "mandatory", "never":
		return true
	default:
		return false
	}
}

// mapperCatalogName 业务作用：限定启动期名称的字符域，保持数据源匹配与静态方法标签不携带控制字符或任意文本。
// 参数说明：
// - name：已经通过上限检查的非空候选名称。
// - datasource：true遵循命名SQL来源的字母数字、下划线、点及连字符规则；false额外允许静态模块路径分隔符。
// 返回：全部字节属于允许的ASCII域时true，不裁剪或折叠大小写。
func mapperCatalogName(name string, datasource bool) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '.' || c == '-' || !datasource && (c == '/' || c == ':') {
			continue
		}
		return false
	}
	return true
}

// Lookup 业务作用：仅从冻结目录取得已声明方法，不因观察未知名称而创建方法或计数槽。
// 参数说明：
// - method：精确静态身份，最多MaxMapperMethodNameBytes；不裁剪、猜测或回退到同名其它目录。
// 返回：绑定原目录的方法句柄；空目录对象、超限或未声明身份拒绝，不执行SQL。
func (c *MapperMethodCatalog) Lookup(method string) (MapperMethod, error) {
	if c == nil || c.state == nil {
		return MapperMethod{}, ErrMapperMethodInvalid
	}
	if len(method) > MaxMapperMethodNameBytes {
		return MapperMethod{}, ErrMapperMethodCapacity
	}
	index, found := c.state.byName[method]
	if !found {
		return MapperMethod{}, ErrMapperMethodUnknown
	}
	return MapperMethod{
		catalog: c.state,
		index:   index,
	}, nil
}

// Methods 业务作用：按声明顺序交付独立方法句柄列表，供启动期预留全部固定观测单元。
// 参数说明: 无。
// 返回：最多MaxMapperMethods个句柄，修改列表不改变原目录；目录零值或空指针拒绝。
func (c *MapperMethodCatalog) Methods() ([]MapperMethod, error) {
	if c == nil || c.state == nil {
		return nil, ErrMapperMethodInvalid
	}
	methods := make([]MapperMethod, len(c.state.methods))
	for i := range methods {
		methods[i] = MapperMethod{
			catalog: c.state,
			index:   i,
		}
	}
	return methods, nil
}

// Description 业务作用：显式读取静态声明副本供策略匹配或受控诊断，保持模板与方法归属不可被观察者改写。
// 参数说明: 无。
// 返回：原冻结声明副本；零值句柄拒绝。SQLTemplate为显式正文，不适合普通日志，也不证明来源权限或SQL合法。
func (m MapperMethod) Description() (MapperMethodConfig, error) {
	if m.catalog == nil || m.index < 0 || m.index >= len(m.catalog.methods) {
		return MapperMethodConfig{}, ErrMapperMethodInvalid
	}
	return m.catalog.methods[m.index], nil
}

// Slot 业务作用：交付目录内固定零基槽位，便于在业务I/O前分配有限观测单元。
// 参数说明: 无。
// 返回：原目录内槽位或零值拒绝；槽位不是跨目录身份、持久ID或数据库授权凭证。
func (m MapperMethod) Slot() (int, error) {
	if _, err := m.Description(); err != nil {
		return 0, err
	}
	return m.index, nil
}

// String 业务作用：目录默认诊断不展开方法、来源或SQL模板。
// 参数说明: 无。
// 返回：固定类型摘要。
func (c MapperMethodCatalog) String() string {
	return "namapper_core.MapperMethodCatalog"
}

// GoString 业务作用：目录详细格式化同样保护声明材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (c MapperMethodCatalog) GoString() string {
	return c.String()
}

// String 业务作用：方法默认诊断不展开SQL或可关联的业务身份。
// 参数说明: 无。
// 返回：固定类型摘要。
func (m MapperMethod) String() string {
	return "namapper_core.MapperMethod"
}

// GoString 业务作用：方法详细格式化同样保持声明材料不透明。
// 参数说明: 无。
// 返回：固定类型摘要。
func (m MapperMethod) GoString() string {
	return m.String()
}
