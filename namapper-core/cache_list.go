package namapper_core

const MaxCacheListItems = 1024
const MaxCacheValueDepth = 32
const MaxCacheValueNodes = 16384

// CacheListArg 业务作用：把完整JSON数组冻结为一个缓存参数，保持元素次序、嵌套结构与标量JSON身份。
// 参数说明：
// - name：明确的有界业务参数名。
// - values：最多MaxCacheListItems个已冻结值；空切片表示JSON空数组，调用期间不得修改。
// 返回：独立数组身份；空或零值元素、深度、节点或JSON展开超限拒绝，不展开成多个SQL绑定或调用宿主方法。
func CacheListArg(name string, values []*CacheArg) (*CacheArg, error) {
	if !orderIdentifier(name, MaxCacheArgNameBytes) {
		return nil, ErrCacheArgInvalid
	}
	if len(values) > MaxCacheListItems {
		return nil, ErrCacheIdentityCapacity
	}
	states := make([]*cacheArgState, len(values))
	size, depth, nodes := 2, 1, 1
	for i, value := range values {
		if value == nil || value.state == nil {
			return nil, ErrCacheArgInvalid
		}
		state := value.state
		if len(state.encoded) != state.jsonBytes || state.valueNodes < 1 {
			return nil, ErrCacheArgInvalid
		}
		size += state.jsonBytes
		if i > 0 {
			size++
		}
		depth = max(depth, state.valueDepth+1)
		nodes += state.valueNodes
		if size > MaxCacheArgJSONBytes || depth > MaxCacheValueDepth || nodes > MaxCacheValueNodes {
			return nil, ErrCacheIdentityCapacity
		}
		states[i] = state
	}
	// 每次出现都占用完整材料预算，复用同一子值不能绕过深度、节点或实际JSON长度的限制。
	encoded := make([]byte, 0, size)
	encoded = append(encoded, '[')
	for i, state := range states {
		if i > 0 {
			encoded = append(encoded, ',')
		}
		encoded = append(encoded, state.encoded...)
	}
	encoded = append(encoded, ']')
	return freezeCacheArg(name, encoded, "", false, depth, nodes)
}
