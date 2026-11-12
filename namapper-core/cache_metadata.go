package namapper_core

import (
	"errors"
	"log/slog"
	"sort"
	"unicode/utf8"
)

const MaxMapperCacheNamespaces = 1024
const MaxMapperCacheNamespaceBytes = 256
const MaxMapperCacheReferenceSlots = 16384
const MaxMapperCacheMetadataBytes = 4 << 20

var ErrMapperCacheCatalogInvalid = errors.New("namapper: invalid cache metadata catalog or namespace")
var ErrMapperCacheCatalogCapacity = errors.New("namapper: cache metadata capacity exceeded")

type MapperCacheMetadata struct {
	Namespace      string
	HasCachedQuery bool
	ClearAlso      []string
	ClearWhen      []string
}

// MapperCacheCatalog 冻结启动期声明的缓存命名空间与一层失效关联，不授予SQL、缓存或生命周期权限。
type MapperCacheCatalog struct {
	state *mapperCacheCatalogState
}

type mapperCacheCatalogState struct {
	metadata []MapperCacheMetadata
	indexes  map[string]int
	reverse  map[string][]string
	needsL2  bool
}

// NewMapperCacheCatalog 业务作用：在启动期冻结完整缓存目录及受控引用，拒绝请求按名称扩张失效目标。
// 参数说明：
// - metadata：最多1024个唯一且非空UTF8命名空间，每个最多256字节；全部正反向引用共最多16384槽且必须属于同目录，名称及重复引用累计最多4MiB。
// 返回：不可变目录，空目录合法；非法名称、重复或目录外引用及超限不交付部分目录，不访问缓存或安装全局状态。
func NewMapperCacheCatalog(metadata []MapperCacheMetadata) (*MapperCacheCatalog, error) {
	if len(metadata) > MaxMapperCacheNamespaces {
		return nil, ErrMapperCacheCatalogCapacity
	}
	state := &mapperCacheCatalogState{
		metadata: make([]MapperCacheMetadata, len(metadata)),
		indexes:  make(map[string]int, len(metadata)),
		reverse:  make(map[string][]string, len(metadata)),
	}
	remainingRefs, remainingBytes := MaxMapperCacheReferenceSlots, MaxMapperCacheMetadataBytes
	for index, entry := range metadata {
		if !validMapperCacheNamespace(entry.Namespace) {
			return nil, ErrMapperCacheCatalogInvalid
		}
		if _, duplicate := state.indexes[entry.Namespace]; duplicate {
			return nil, ErrMapperCacheCatalogInvalid
		}
		if len(entry.ClearAlso) > remainingRefs || len(entry.ClearWhen) > remainingRefs-len(entry.ClearAlso) {
			return nil, ErrMapperCacheCatalogCapacity
		}
		remainingRefs -= len(entry.ClearAlso) + len(entry.ClearWhen)
		if len(entry.Namespace) > remainingBytes {
			return nil, ErrMapperCacheCatalogCapacity
		}
		remainingBytes -= len(entry.Namespace)
		for _, references := range [][]string{entry.ClearAlso, entry.ClearWhen} {
			for _, name := range references {
				if !validMapperCacheNamespace(name) {
					return nil, ErrMapperCacheCatalogInvalid
				}
				// 重复引用同样占据启动材料与验证工作，不能先去重再绕过总预算。
				if len(name) > remainingBytes {
					return nil, ErrMapperCacheCatalogCapacity
				}
				remainingBytes -= len(name)
			}
		}
		state.metadata[index] = MapperCacheMetadata{
			Namespace:      entry.Namespace,
			HasCachedQuery: entry.HasCachedQuery,
			ClearAlso:      append([]string(nil), entry.ClearAlso...),
			ClearWhen:      append([]string(nil), entry.ClearWhen...),
		}
		state.indexes[entry.Namespace] = index
		state.needsL2 = state.needsL2 || entry.HasCachedQuery
	}
	for _, entry := range state.metadata {
		for _, name := range entry.ClearAlso {
			if _, known := state.indexes[name]; !known {
				// 启动目录尚未确认的命名空间不能获得后续删除权限。
				return nil, ErrMapperCacheCatalogInvalid
			}
		}
		for _, name := range entry.ClearWhen {
			if _, known := state.indexes[name]; !known {
				return nil, ErrMapperCacheCatalogInvalid
			}
			state.reverse[name] = append(state.reverse[name], entry.Namespace)
		}
	}
	return &MapperCacheCatalog{state: state}, nil
}

// ClearTargets 业务作用：为已声明来源计算本次写操作的一层正反向缓存失效目标，循环引用不触发递归扩张。
// 参数说明：
// - namespace：原目录中的已知发起命名空间，不能由任意请求创建新来源。
// - flushReferences：false仅当前命名空间；true同时展开其ClearAlso及直接声明ClearWhen包含它的命名空间。
// 返回：去重后按原UTF8字节排序的独立完整列表；未知命名空间或零目录拒绝，不执行删除、不登记事务回调或承诺已提交。
func (c *MapperCacheCatalog) ClearTargets(namespace string, flushReferences bool) ([]string, error) {
	if c == nil || c.state == nil {
		return nil, ErrMapperCacheCatalogInvalid
	}
	// 运行期参数先满足固定字节预算，再进入哈希查找，目录外长字符串不能扩大验证工作。
	if !validMapperCacheNamespace(namespace) {
		return nil, ErrMapperCacheCatalogInvalid
	}
	state := c.state
	index, known := state.indexes[namespace]
	if !known {
		// 请求中的目录外名称不能成为实际删除候选，防止绕过启动声明扩张失效范围。
		return nil, ErrMapperCacheCatalogInvalid
	}
	if !flushReferences {
		return []string{namespace}, nil
	}
	targets := map[string]struct{}{
		namespace: {},
	}
	for _, name := range state.metadata[index].ClearAlso {
		targets[name] = struct{}{}
	}
	for _, name := range state.reverse[namespace] {
		targets[name] = struct{}{}
	}
	result := make([]string, 0, len(targets))
	for name := range targets {
		result = append(result, name)
	}
	sort.Strings(result)
	return result, nil
}

// RequiresL2 业务作用：报告原静态目录是否声明了默认缓存查询，供宿主在开放业务前完成后端存在性校验。
// 参数说明: 无。
// 返回：任一原声明HasCachedQuery为true时true；零目录拒绝，不探测后端或把配置声明当作缓存已就绪。
func (c *MapperCacheCatalog) RequiresL2() (bool, error) {
	if c == nil || c.state == nil {
		return false, ErrMapperCacheCatalogInvalid
	}
	return c.state.needsL2, nil
}

// Metadata 业务作用：交付原目录的独立声明副本，使宿主可核对启动配置而不能改写既有失效图。
// 参数说明: 无。
// 返回：按输入顺序保留完整正反向声明及重复槽；零目录拒绝，不包含任何运行中缓存或SQL句柄。
func (c *MapperCacheCatalog) Metadata() ([]MapperCacheMetadata, error) {
	if c == nil || c.state == nil {
		return nil, ErrMapperCacheCatalogInvalid
	}
	result := make([]MapperCacheMetadata, len(c.state.metadata))
	for index, entry := range c.state.metadata {
		result[index] = MapperCacheMetadata{
			Namespace:      entry.Namespace,
			HasCachedQuery: entry.HasCachedQuery,
			ClearAlso:      append([]string(nil), entry.ClearAlso...),
			ClearWhen:      append([]string(nil), entry.ClearWhen...),
		}
	}
	return result, nil
}

// validMapperCacheNamespace 业务作用：限制目录内可保留的非空UTF8缓存身份，不裁剪或合并不同命名空间。
// 参数说明：
// - name：启动声明或引用的完整原命名空间。
// 返回：非空、UTF8合法且最多256字节时true，不推断SQL来源、租户或缓存授权。
func validMapperCacheNamespace(name string) bool {
	return len(name) > 0 && len(name) <= MaxMapperCacheNamespaceBytes && utf8.ValidString(name)
}

// String 业务作用：默认诊断不展开缓存命名空间与关联目录。
// 参数说明: 无。
// 返回：固定类型摘要。
func (c MapperCacheCatalog) String() string {
	return "namapper_core.MapperCacheCatalog"
}

// GoString 业务作用：详细格式化同样保持原缓存目录材料私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (c MapperCacheCatalog) GoString() string {
	return c.String()
}

// LogValue 业务作用：结构化日志不遍历原命名空间或失效引用。
// 参数说明: 无。
// 返回：固定类型摘要。
func (c MapperCacheCatalog) LogValue() slog.Value {
	return slog.StringValue(c.String())
}
