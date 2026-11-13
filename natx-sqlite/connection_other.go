//go:build !linux && !darwin

package natxsqlite

type unavailableConnectionBackend struct{}

// nativeConnectionSupported 业务作用：在缺少受检原生能力的平台或构建明确拒绝，不尝试弱替代数据库。
// 参数说明: 无。
// 返回：false，不执行文件或进程IO。
func nativeConnectionSupported() bool {
	return false
}

// newConnectionBackend 业务作用：维持未支持构建的封闭后端类型，不提供通用driver注入。
// 参数说明：
// - file：原文件实例，不访问其材料。
// - options：原策略，不执行其中任何动作。
// 返回：只会明确拒绝的空后端，不取得资源。
func newConnectionBackend(file *fileState, options ConnectionOptions) connectionBackend {
	return unavailableConnectionBackend{}
}

// open 业务作用：防止未支持构建以空结果伪造已准备连接。
// 参数说明：
// - budget：原预算，不在该构建执行任何原生操作。
// 返回：固定不支持错误，无部分能力或后台责任。
func (b unavailableConnectionBackend) open(budget connectionBudget) (ConnectionCapabilities, error) {
	return ConnectionCapabilities{}, ErrConnectionUnsupported
}

// close 业务作用：收敛未取得任何原生资源的空后端。
// 参数说明: 无。
// 返回：nil，不声称任何真实连接曾被创建。
func (b unavailableConnectionBackend) close() error {
	return nil
}
