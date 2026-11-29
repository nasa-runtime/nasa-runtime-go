# nanum

提供接收 `big.Int` 的有界定点运算、Decimal 与舍入辅助。导入 `nasa/nanum`，适合在明确小数位和舍入规则下计算金额、价格及数量。

## 初始化与使用

固定小数位以整数表示：实际值为整数除以 10 的 scale 次方。`Add`、`Subtract` 处理整数；`Multiply`、`Divide` 明确指定 scale，带 Rounding 的入口显式指定舍入模式。

可变小数位使用 `ParseDecimal`，再调用 `AddDecimal`、`MultiplyDecimal`、`DivideDecimalMode` 或 `AlignDecimal`。优先从十进制字符串构造，float64 已经丢失的十进制精度不能靠后续 Decimal 恢复。

```go
price, err := nanum.ParseDecimal("12.34")
if err != nil {
    return err
}
quantity, err := nanum.ParseDecimal("3")
if err != nil {
    return err
}
amount, err := nanum.MultiplyDecimal(price, quantity)
```

## 精度与边界

scale 和舍入是业务合同，调用链需保持一致；截断、向上/向下与四舍五入不能互换。除零、不可表示范围和非法精度通过错误或对应入口的约定处理，不能忽略错误后继续落账。

`ToFixedStr` 接收十进制和科学计数法文本，允许首尾空白。数字分隔符、十六进制文本和非有限值返回解析错误。文本经 `float64` 转换，半数朝正无穷量化。

定点入口使用有符号 128 位系数，默认与最大 scale 都为 8。`Decimal` 保留任意精度整数系数和 `int64` scale，适合精确金额和超过八位小数的商。`ParseDecimal` 使用原输入，允许系数中数字后的下划线以及可选科学计数法。首尾空白或超出范围的最终 scale 返回 `ParseErr`。

加减、除法和对齐在物化十进制幂之前验证跨度，超过 `MaxDecimalExpansion` 的展开返回 `ScaleErr`。零系数在无需展开时仍保留目标精度。`NewDecimalRaw` 复制原系数，`Unscaled()` 返回可独立修改的系数。`Cmp` 按数值比较不同表示精度。`String()` 在允许的跨度内输出普通十进制，极端 scale 使用等值指数文本。宿主负责限制外部输入的系数长度和聚合项数。

JSON 发送使用精确十进制字符串，便于接收方保留宽系数和小数尾零。接收支持字符串或原始数字 token，直接使用原文本取值。`null`、复合类型或越界 scale 会被拒绝，并保留接收变量的原值。序列化的零统一为 `"0"`，部分负 scale 数值使用普通整数表示。业务若依赖原表示精度，应单独传递 `Scale()`。

## 配置与观测

无全局 YAML、外部资源或后台任务。业务将币种精度、最小变动单位与舍入策略投影到参数，观察 NumericError 和计算耗时。格式化输出不代表通过交易或财务规则校验。

[源码入口](numeric.go) · [Decimal](decimal.go)
