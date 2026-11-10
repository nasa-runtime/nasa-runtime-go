package naoutbox_pgsql

import (
	"context"

	"nasa/natx"
)

// SourceIdentity 业务作用：向组合写入端交付原Outbox固定来源描述，避免按同名资源重新绑定事务。
// 参数说明: 无。
// 返回：构造时冻结的来源身份；空或零值为无效身份，不授予事务或连接控制权。
func (o *PostgreSQLOutbox) SourceIdentity() natx.SourceIdentity {
	if o == nil || o.state == nil {
		return natx.SourceIdentity{}
	}
	return o.state.identity
}

// RequireTransaction 业务作用：在组合写入端生成材料之前核对活跃同源事务，阻止缺失上下文回退为独立提交。
// 参数说明：
// - ctx：原业务事务context，后续追加仍须使用该context重新核验。
// 返回：当前来源和事务有效时nil；拒绝撤销已有SQL作用域提交资格，不执行SQL、取替代池或预留追加额度。
func (o *PostgreSQLOutbox) RequireTransaction(ctx context.Context) error {
	if o == nil || o.state == nil || ctx == nil {
		return failure(reject(ctx, ErrInvalid))
	}
	if cause := ctx.Err(); cause != nil {
		return failure(reject(ctx, cause))
	}
	if o.state.source.Identity() != o.state.identity {
		// 同名新代际不能继承原Outbox的业务事务资格，材料生成前即阻断后续副作用。
		return failure(reject(ctx, ErrInvalid))
	}
	// 来源缺席或跨源时只能撤销原作用域，不能通过另取连接补足事务证据。
	if _, err := o.state.source.Conn(ctx); err != nil {
		return failure(reject(ctx, err))
	}
	return nil
}
