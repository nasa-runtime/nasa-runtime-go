package natxsqlite

import (
	"context"
	"reflect"
)

// AfterCommitOnce 业务作用：让同一物理事务中的多个组件按稳定动作身份共用一次提交后意图，不扩大通知集合或执行权限。
// 参数说明：
// - ctx：活跃原同源环境事务context，同源嵌套共享动作集合。
// - key：指向非零大小对象的非nil普通指针，代表同一个完整动作，不接受业务字符串、地址数字或零大小对象。
// - callback：首次登记的有效动作，同key后续有效回调不替换、不执行。
// 返回：复用原Notification状态或新增一条，首次登记顺序保持；非法声明或新身份超量使原事务只能回滚，旧封闭域不能复用。
func (s *DataSource) AfterCommitOnce(ctx context.Context, key any, callback func(context.Context) error) (*Notification, error) {
	return s.registerAfterCommit(ctx, key, callback, true)
}

// validNotificationKey 业务作用：限定可安全比较的动作所有者身份，避免任意值比较或零大小地址合并导致不同动作被合并。
// 参数说明：
// - key：业务显式提供的稳定对象身份，不读取其内容或调用任何方法。
// 返回：仅非nil普通指针且指向对象的静态大小大于零时true，不分配全局身份表。
func validNotificationKey(key any) bool {
	if key == nil {
		return false
	}
	value := reflect.ValueOf(key)
	return value.Kind() == reflect.Pointer && !value.IsNil() && value.Type().Elem().Size() > 0
}
