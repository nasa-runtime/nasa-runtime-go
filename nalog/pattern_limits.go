package nalog

import "errors"

// 编译额度限制配置本身的解析、递归和静态填充，不限制调用者提供的消息及属性总字节。
const (
	MaxPatternBytes        = 16 << 10
	MaxPatternDepth        = 32
	MaxPatternItems        = 4096
	MaxPatternWidth        = 4096
	MaxPatternPadding      = 64 << 10
	MaxPatternLoggerLength = 4096
)

// ErrPatternLimit 表示格式声明超过固定编译额度，不能安装为运行输出规则。
var ErrPatternLimit = errors.New("log pattern capacity exhausted")

// reserveItem 业务作用：在加入当前层或解析子层前累计预留格式节点，避免嵌套声明绕过总量限制。
// 参数说明: 无。
// 返回：额度内成功；达到固定节点上限时拒绝，不交付部分编译结果。
func (p *parser) reserveItem() error {
	if p.items == MaxPatternItems {
		return ErrPatternLimit
	}
	p.items++
	return nil
}
