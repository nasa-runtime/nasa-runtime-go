package cacheable

import (
	"bytes"
	"context"
	"encoding/json"
	"reflect"
	"unicode/utf8"
)

// GetOrLoadGroupedJSON 业务作用：按业务类型读取分组缓存，无法解码的旧值沿原单飞和回填合同重新加载。
// 参数说明：
// - ctx：本次真实读取、加载和命令的取消及期限。
// - cache：原 Redis Hash 分组缓存。
// - group：完整 Redis Hash 键。
// - field：组内准确字段；同一身份的所有使用者须使用兼容类型与 JSON 表达。
// - loader：同步取得原业务数据，成功值必须可用约定的 JSON 编码保存。
// 返回：解码后独立持有的类型化结果；回源及编码错误传播而不覆盖原缓存，空值按 JSON 原样缓存。
func GetOrLoadGroupedJSON[T any](ctx context.Context, cache *GroupedCache, group string, field string,
	loader func(context.Context) (T, error)) (T, error) {
	var zero T
	if cache == nil || loader == nil {
		return zero, ErrGroupedCacheConfig
	}
	if ctx == nil {
		return zero, ErrGroupedCacheContext
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	data, err := cache.getOrLoad(ctx, group, field, func(raw []byte) bool {
		_, err := decodeGroupedJSON[T](raw)
		return err == nil
	}, func(load context.Context) ([]byte, error) {
		if err := load.Err(); err != nil {
			return nil, err
		}
		value, err := loader(load)
		if err != nil {
			return nil, err
		}
		return json.Marshal(value)
	})
	if err != nil {
		return zero, err
	}
	return decodeGroupedJSON[T](data)
}

// decodeGroupedJSON 业务作用：验证缓存值可以还原为确切业务类型，保留可空值与污染值的不同含义。
// 参数说明：
// - data：一条原 Redis 缓存或本次负载产生的 JSON 字节。
// 返回：独立解码结果。非法 UTF-8、结构错误与非空目标收到 null 时返回解码错误。
func decodeGroupedJSON[T any](data []byte) (T, error) {
	var value T
	if !utf8.Valid(data) {
		return value, &json.UnmarshalTypeError{
			Value: "invalid UTF-8",
			Type:  reflect.TypeFor[T](),
		}
	}
	if bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
		// 已缓存的空值只承载可空类型；encoding/json 的标量忽略行为会把坏值误当成有效零值。
		if _, custom := any(&value).(json.Unmarshaler); !custom {
			target := reflect.TypeFor[T]()
			switch target.Kind() {
			case reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
			default:
				return value, &json.UnmarshalTypeError{
					Value: "null",
					Type:  target,
				}
			}
		}
	}
	err := json.Unmarshal(data, &value)
	return value, err
}
