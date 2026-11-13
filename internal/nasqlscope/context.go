// Package nasqlscope 传播组件间的SQL控制域身份，拒绝跨后端的隐式取池与独立副作用。
package nasqlscope

import "context"

type Backend uint8

const (
	Natx Backend = iota + 1
	SQLite
)

type key struct{}

type marker struct {
	backend Backend
	refuse  func(error) error
}

// Mark 业务作用：绑定原SQL域的固定后端和短内存撤权函数，不建立全局登记或授予执行与关闭权。
// 参数说明：
// - ctx：本组件已准备的原作用域context，不能是任意替换来源。
// - backend：两个固定后端之一。
// - refuse：本组件私有状态的撤权操作，须拒绝旧域影响后来的使用者，不得执行宿主回调或日志IO。
// 返回：传播同一原域身份的context；只供组件构造实际域时使用，不能代替原SQL资格复验。
func Mark(ctx context.Context, backend Backend, refuse func(error) error) context.Context {
	return context.WithValue(ctx, key{}, marker{
		backend: backend,
		refuse:  refuse,
	})
}

// RejectForeign 业务作用：在任何取池、事务或控制副作用之前撤销不同后端原域资格，防止静默退回独立连接。
// 参数说明：
// - ctx：入口捕获的原context，可为nil。
// - backend：当前入口所属固定后端。
// - reason：当前入口的固定作用域拒绝，不包含宿主错误材料。
// 返回：没有其它后端标记时nil；发现标记先调用原撤权，再返回固定错误，不创建SQL或计时任务。
func RejectForeign(ctx context.Context, backend Backend, reason error) error {
	if ctx == nil {
		return nil
	}
	original, exists := ctx.Value(key{}).(marker)
	if !exists || original.backend == backend {
		return nil
	}
	return original.refuse(reason)
}
