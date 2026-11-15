# RedisJob状态与结果协议

导入`nasa/nadis/job`，显式核对RedisJob持久记录与消息中的封闭状态和Handler结果。
线名与Java、Rust共同协议一致，JSON使用名称字符串，Go常量的数值序号不参与消息或持久身份。
本包只提供协议值，不连接Redis，不启动调度器、执行器、续租或Fanout任务。

## 封闭名称

| 类型 | 解析入口 | 线名 |
| --- | --- | --- |
| State | ParseState | CREATED、QUEUED、BLOCKED、RUNNING、RETRY_WAIT、FANOUT_CREATING、WAITING_CHILDREN、AWAITING_CAPABILITY、AWAITING_RECEIPT、RECEIVED、SUCCEEDED、FAILED、DEAD、SKIPPED、CANCELLED |
| DefinitionState | ParseDefinitionState | DISABLED、ENABLED、PAUSED、CONFLICT、DELETED |
| ResultCode | ParseResultCode | SUCCESS、RETRY、FAIL_PERMANENT、CANCELLED、TIMEOUT |

解析要求精确名称，不去空白、改大小写或把未知值转为默认状态。
每个类型的WireName返回共享线名；零值和未声明的整数返回ErrWireValue。
标准MarshalText和UnmarshalText也使用同一精确名称，JSON对象的枚举键使用线名而非数值序号；
文本解码同样先完整验证再替换，失败保留原值。
State.Terminal只把SUCCEEDED、FAILED、DEAD、SKIPPED、CANCELLED识别为终态，未知状态同样拒绝。
枚举数值没有状态推进顺序，不能通过大小比较决定合法迁移。

```go
package main

import (
	"encoding/json"
	"fmt"

	job "nasa/nadis/job"
)

// main 业务作用：读取共享线名并在完整JSON解码后检查终态类别。
// 参数说明: 无。
// 返回：输出规范状态和分类；无效输入立即终止，不执行Redis动作。
func main() {
	state, err := job.ParseState("RUNNING")
	if err != nil {
		panic(err)
	}
	body, err := json.Marshal(state)
	if err != nil {
		panic(err)
	}
	fmt.Println(string(body))
	if err := json.Unmarshal([]byte(`"SUCCEEDED"`), &state); err != nil {
		panic(err)
	}
	terminal, err := state.Terminal()
	if err != nil {
		panic(err)
	}
	fmt.Println(terminal)
}
```

## JSON与对象复用

三个类型都实现JSON整值编码与解码。只写出已知名称字符串，未知整数不产生部分编码。
解码只接受一个JSON字符串，其解码后名称仍须精确匹配；null、数字、布尔、数组、对象及未知名称拒绝。
成功后才整体替换接收者，失败保留原值，不把null当成成功、停用或空状态。

单个JSON输入最多MaxWireJSONBytes，即256字节，包含字符串转义与外围JSON空白；
线名解析最多32字节。语法、类型、未知值和容量拒绝均为固定ErrWireValue，错误不包含输入正文。
包外JSON对象的必填字段和缺失语义仍须由对应消息或记录读取器验证。

## 执行权边界

状态名及终态判定只解释记录，不验证owner、attempt token、assignment epoch、租约或当前角色。
RUNNING不授予业务写权，终态记录也不证明本地Handler及全部defer已退出。
定义状态不能替代持久CAS，结果码不自动发起重试、ACK、取消或外部补偿。

当前不提供任务定义、键布局、运行身份、共享Lua调用、Worker能力登记、调度、执行或接管。
这些协议值不能单独建立混合语言运行节点，不能从读取名称相同推导运行时已经互通。
