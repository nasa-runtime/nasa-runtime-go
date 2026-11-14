package namappersqlite

import (
	"context"
	"errors"
	"strings"
	"unicode"

	core "nasa/namapper-core"
	sqlite "nasa/natx-sqlite"
)

var ErrReturningResult = errors.New("namapper-sqlite: returning query result rejected")

type ReturningQueryConfig[T any] struct {
	Method          string
	Nodes           []core.SQLNode
	Options         sqlite.StatementOptions
	MaxAffectedRows uint64
	MaxTotalChanges uint64
	Decode          func(context.Context, Row) (T, error)
}

type queryPolicy struct {
	stream   bool
	columns  int
	write    bool
	affected uint64
	total    uint64
}

// NewReturningQuery 业务作用：冻结只能在原同源事务内执行的显式DML结果映射，写后映射或预算失败不能静默提交。
// 参数说明：
// - ctx：独立准备context，不接受任何受管SQL域。
// - client：固定原SQLite来源与静态目录。
// - config：query操作与mandatory目录身份、明确Write=true的INSERT/UPDATE/DELETE节点、完整预算、双影响量正上限及必填同步映射。
// 返回：复用Run/One/Optional/ForEach的原受管Query；实际RETURNING列与影响量须完整原生执行后确认，不创建事务或自动重试。
func NewReturningQuery[T any](ctx context.Context, client *Client, config ReturningQueryConfig[T]) (*Query[T], error) {
	return newQuery(ctx, client, QueryConfig[T]{
		Method:  config.Method,
		Nodes:   config.Nodes,
		Options: config.Options,
		Decode:  config.Decode,
	}, queryPolicy{
		write:    true,
		affected: config.MaxAffectedRows,
		total:    config.MaxTotalChanges,
	})
}

// dmlOperation 业务作用：只接受以明确DML首词起始的受信模板，不把通用SQL、注释或WITH隐式提升为写声明。
// 参数说明：
// - text：已渲染并受总字节预算限制的完整静态SQL。
// 返回：大小写无关的insert/update/delete固定标识；其它首词返回空，不执行SQL或猜测完整语法。
func dmlOperation(text string) string {
	end := strings.IndexFunc(text, unicode.IsSpace)
	if end < 0 {
		end = len(text)
	}
	for _, operation := range [...]string{"insert", "update", "delete"} {
		if strings.EqualFold(text[:end], operation) {
			return operation
		}
	}
	return ""
}
