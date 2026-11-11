package namapper_pgsql

import (
	"database/sql"
	"database/sql/driver"
	"errors"
	"reflect"
)

var ErrArgumentValue = errors.New("namapper-pgsql: invalid PostgreSQL argument value")

var valuerType = reflect.TypeFor[driver.Valuer]()

// resolveArguments 业务作用：在驱动取得事务借用锁之前同步完成宿主参数回调，防止异常退出遗留无法回滚的连接责任。
// 参数说明：
// - args：本次调用已经复制的参数列表；只替换该列表中的值，不修改宿主对象图。
// 返回：所有参数已去除宿主Valuer及间接指针；任一回调失败或值不成立时保留原原因，尚不执行SQL。
func resolveArguments(args []any) error {
	for i, value := range args {
		if named, ok := value.(sql.NamedArg); ok {
			if named.Name != "" {
				return ErrArgumentValue
			}
			value = named.Value
		}
		resolved, err := resolveArgument(value)
		if err != nil {
			return err
		}
		args[i] = resolved
	}
	return nil
}

// resolveArgument 业务作用：保留PostgreSQL参数的空指针及原数值类型，同时有界解除可能执行宿主回调的间接层。
// 参数说明：
// - value：按位置声明的单个参数，间接指针最多32层。
// 返回：交由绑定PostgreSQL驱动按其类型合同转换的值；Valuer只调用一次，原panic和Goexit继续沿当前作用域退出。
func resolveArgument(value any) (any, error) {
	for depth := 0; depth <= 32; depth++ {
		if driver.IsValue(value) {
			return value, nil
		}
		reflected := reflect.ValueOf(value)
		if valuer, ok := value.(driver.Valuer); ok {
			// 值接收者的自动指针方法遇到nil时按SQL NULL处理，避免在调用包装层制造panic。
			if reflected.Kind() == reflect.Pointer && reflected.IsNil() && reflected.Type().Elem().Implements(valuerType) {
				return nil, nil
			}
			result, err := valuer.Value()
			if err != nil {
				return nil, err
			}
			if driver.IsValue(result) {
				return result, nil
			}
			if unsigned, ok := result.(uint64); ok {
				return unsigned, nil
			}
			return nil, ErrArgumentValue
		}
		if reflected.Kind() != reflect.Pointer {
			return value, nil
		}
		if reflected.IsNil() {
			return nil, nil
		}
		if depth == 32 {
			return nil, ErrArgumentValue
		}
		value = reflected.Elem().Interface()
	}
	return nil, ErrArgumentValue
}
