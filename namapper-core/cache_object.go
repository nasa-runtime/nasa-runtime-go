package namapper_core

import "sort"

const MaxCacheObjectFields = 1024
const MaxCacheObjectKeyBytes = 1024

type CacheObjectField struct {
	Name  string
	Value *CacheArg
}

type cacheObjectMember struct {
	name  string
	value *cacheArgState
}

// CacheObjectArg 业务作用：按UTF8成员名固定顺序冻结完整JSON对象，避免输入枚举次序改变共享缓存身份。
// 参数说明：
// - name：明确的有界业务参数名。
// - fields：最多MaxCacheObjectFields项；成员原名可为空，须合法UTF8且最多MaxCacheObjectKeyBytes，值必须已冻结。
// 返回：独立对象身份；重复成员、非法子值、深度、节点或JSON展开超限拒绝，不调用宿主编码器或比较器。
func CacheObjectArg(name string, fields []CacheObjectField) (*CacheArg, error) {
	if !orderIdentifier(name, MaxCacheArgNameBytes) {
		return nil, ErrCacheArgInvalid
	}
	if len(fields) > MaxCacheObjectFields {
		return nil, ErrCacheIdentityCapacity
	}
	members := make([]cacheObjectMember, len(fields))
	seen := make(map[string]struct{}, len(fields))
	size, depth, nodes := 2, 1, 1
	for i, field := range fields {
		if len(field.Name) > MaxCacheObjectKeyBytes {
			return nil, ErrCacheIdentityCapacity
		}
		keyBytes, err := cacheStringSize(field.Name)
		if err != nil {
			return nil, err
		}
		// 同一成员只能有一份业务值，不能以枚举顺序决定哪一项进入缓存身份。
		if _, duplicate := seen[field.Name]; duplicate {
			return nil, ErrCacheArgInvalid
		}
		if field.Value == nil || field.Value.state == nil {
			return nil, ErrCacheArgInvalid
		}
		value := field.Value.state
		if len(value.encoded) != value.jsonBytes || value.valueNodes < 1 {
			return nil, ErrCacheArgInvalid
		}
		size += keyBytes + 1 + value.jsonBytes
		if i > 0 {
			size++
		}
		depth = max(depth, value.valueDepth+1)
		nodes += 1 + value.valueNodes
		if size > MaxCacheArgJSONBytes || depth > MaxCacheValueDepth || nodes > MaxCacheValueNodes {
			return nil, ErrCacheIdentityCapacity
		}
		seen[field.Name] = struct{}{}
		members[i] = cacheObjectMember{
			name:  field.Name,
			value: value,
		}
	}
	// 全部材料先通过预算，再固定原UTF8名称顺序；不依赖宿主map顺序或带副作用的比较器。
	sort.Slice(members, func(i, j int) bool {
		return members[i].name < members[j].name
	})
	encoded := make([]byte, 0, size)
	encoded = append(encoded, '{')
	for i, member := range members {
		if i > 0 {
			encoded = append(encoded, ',')
		}
		encoded = appendCacheString(encoded, member.name)
		encoded = append(encoded, ':')
		encoded = append(encoded, member.value.encoded...)
	}
	encoded = append(encoded, '}')
	return freezeCacheArg(name, encoded, "", false, depth, nodes)
}
