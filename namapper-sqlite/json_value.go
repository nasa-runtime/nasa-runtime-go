package namappersqlite

import (
	core "nasa/namapper-core"
	sqlite "nasa/natx-sqlite"
)

// JSONSQLValue 业务作用：把原受检JSON树经显式JSON参数合同转为SQLite Text，避免再次调用宿主序列化而偏离原值。
// 参数说明：
// - value：Core.NewCacheSQLJSONValue产生的冻结值，沿用单值字节、深度与节点预算。
// 返回：完整规范JSON文本参数；零句柄或绑定不成立拒绝，不执行SQL、宿主Marshal、全局登记或缓存写入，JSON null仍为Text。
func JSONSQLValue(value core.CacheSQLJSONValue) (sqlite.SQLValue, error) {
	binding, err := core.NewCacheSQLBindings([]core.CacheSQLParameter{{
		Kind: core.CacheSQLJSON,
	}})
	if err != nil {
		return sqlite.SQLValue{}, err
	}
	arguments, err := binding.Bind([]any{value})
	if err != nil {
		return sqlite.SQLValue{}, err
	}
	values, err := arguments.Values()
	if err != nil {
		return sqlite.SQLValue{}, err
	}
	// 只接纳原显式JSON合同的唯一文本产物，不能把缺席或其它类型猜作NULL或业务JSON。
	if len(values) != 1 {
		return sqlite.SQLValue{}, ErrInvalid
	}
	text, valid := values[0].(string)
	if !valid {
		return sqlite.SQLValue{}, ErrInvalid
	}
	return sqlite.SQLValue{
		Kind: sqlite.Text,
		Text: text,
	}, nil
}
