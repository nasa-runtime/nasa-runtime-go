package namappersqlite

import (
	"context"
	"errors"

	core "nasa/namapper-core"
	sqlite "nasa/natx-sqlite"
)

var ErrScalarColumn = errors.New("namapper-sqlite: scalar column count rejected")

type ScalarQueryConfig[T any] struct {
	Method  string
	Nodes   []core.SQLNode
	Options sqlite.StatementOptions
	Decode  func(context.Context, sqlite.SQLValue) (T, error)
}

// NewScalarQuery 业务作用：冻结严格单列只读查询与显式SQLite值转换，保留NULL和空结果的不同业务事实。
// 参数说明：
// - ctx：独立启动context，不允许受管SQL域。
// - client：固定原SQLite来源与静态方法目录。
// - config：精确方法、同模板节点、完整只读预算和必填同步值转换，不执行隐式Scanner或数值转换。
// 返回：复用Run、One、Optional和ForEach的原受管Query；实际列数在完整结果元数据处检查，零行多列同样拒绝。
func NewScalarQuery[T any](ctx context.Context, client *Client, config ScalarQueryConfig[T]) (*Query[T], error) {
	return newScalarQuery(ctx, client, config, queryPolicy{})
}

// newScalarQuery 业务作用：在任何宿主回调之前冻结单列转换与读写合同，共同保留完整结果和原事务保护。
// 参数说明：
// - ctx：独立准备context，实际来源检查仍由原Source受管。
// - client：固定原SQLite来源与静态方法目录。
// - config：受信模板、完整预算与显式SQLValue转换。
// - policy：只读、stream或mandatory写返回权限及双影响量上限，列数在此固定为一。
// 返回：严格单列Query；没有转换函数时拒绝，不执行SQL或隐式宿主类型转换。
func newScalarQuery[T any](ctx context.Context, client *Client, config ScalarQueryConfig[T], policy queryPolicy) (*Query[T], error) {
	if config.Decode == nil {
		observePreparation(false)
		return nil, ErrInvalid
	}
	decode := config.Decode
	policy.columns = 1
	return newQuery(ctx, client, QueryConfig[T]{
		Method:  config.Method,
		Nodes:   config.Nodes,
		Options: config.Options,
		Decode:  scalarRowDecoder(decode),
	}, policy)
}

// scalarRowDecoder 业务作用：在原Row令牌内显式读取唯一单元格，封闭映射和读取首错仍由原执行域承担。
// 参数说明：
// - decode：已经核对非nil的原SQLValue转换函数，不进行隐式Scanner或类型窄化。
// 返回：供原Query或stream复用的同步Row解码器，Value失败不调用转换，成功交付已独立复制的值。
func scalarRowDecoder[T any](decode func(context.Context, sqlite.SQLValue) (T, error)) func(context.Context, Row) (T, error) {
	return func(ctx context.Context, row Row) (T, error) {
		value, err := row.Value(0)
		if err != nil {
			var zero T
			return zero, err
		}
		// Value已经复制BLOB并记录行访问，业务只接收显式值，不取得行令牌或原生控制权。
		return decode(ctx, value)
	}
}
