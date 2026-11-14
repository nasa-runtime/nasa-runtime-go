package namapper_core

import (
	"math"
	"time"
)

// ObserveMapperCallWithOutcome 业务作用：由受管适配器提交固定逻辑终态，避免在资源责任边界外探测宿主context或遍历原错误材料。
// 参数说明：
// - observer：为原静态方法目录预留的独立计数域。
// - method：必须属于observer原目录的冻结身份，不接受同名目录或数字槽位替代。
// - action：同步执行并等待全部业务defer后交付原值、固定MapperCallOutcome及原错误；适配器须在自己的真实执行域内完成资格和取消检查。
// 返回：正常时完整保留业务值及原错误引用，不访问Error、Is或Unwrap；未知声明只按Error计数，不改写业务返回，panic与Goexit沿原栈退出。
func ObserveMapperCallWithOutcome[T any](observer *MapperCallObserver, method MapperMethod, action func(*MapperCallScope) (T, MapperCallOutcome, error)) (value T, err error) {
	if observer == nil || observer.state == nil || action == nil || method.catalog != observer.state.catalog || method.index < 0 || method.index >= len(observer.state.cells) {
		return value, ErrMapperObservationInvalid
	}
	cell := &observer.state.cells[method.index]
	cell.mu.Lock()
	if cell.open == math.MaxUint64 {
		cell.mu.Unlock()
		return value, ErrMapperObservationInvalid
	}
	cell.open++
	cell.mu.Unlock()
	start := time.Now()
	scopeState := &mapperCallScopeState{
		active: true,
		path:   MapperCallPreExecution,
	}
	scope := &MapperCallScope{state: scopeState}
	finished := false
	defer func() {
		// Goexit仍要等待正文实际展开，不能由观察超时或错误分类提前归还在途数。
		if !finished {
			finishMapperCall(cell, scopeState, MapperCallCancelled, start)
		}
	}()
	returned := false
	var panicValue any
	outcome := MapperCallError
	func() {
		defer func() {
			if !returned {
				panicValue = recover()
			}
		}()
		// 控制权始终由适配器的原执行域取得；这里不运行context预检，也不以错误对象补推业务终态。
		value, outcome, err = action(scope)
		if outcome < MapperCallOK || outcome > MapperCallPanic {
			outcome = MapperCallError
		}
		returned = true
	}()
	if !returned {
		// 正常返回证据独立于panic值，panic(nil)不能被误当成成功或Goexit。
		finishMapperCall(cell, scopeState, MapperCallPanic, start)
		finished = true
		panic(panicValue)
	}
	finishMapperCall(cell, scopeState, outcome, start)
	finished = true
	return value, err
}
