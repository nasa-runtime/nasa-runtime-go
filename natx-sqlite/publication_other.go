//go:build !linux && !darwin

package natxsqlite

// reservePublication 业务作用：无文件权威的平台不创建备份候选或伪造发布锁。
// 参数说明：
// - destination：宿主目标声明，不执行路径IO。
// 返回：固定不支持错误，无资源或副作用。
func reservePublication(destination string) (*publicationState, error) {
	return nil, ErrFileUnsupported
}

// publish 业务作用：阻止未支持平台产生未经文件权威保护的目标。
// 参数说明：
// - check：框架资格复验，不在未支持平台调用。
// 返回：固定不支持错误，无发布。
func (p *publicationState) publish(check func() error) error {
	return ErrFileUnsupported
}

// finish 业务作用：统一未取得候选的维护清理接口，不声称释放不存在的权威。
// 参数说明: 无。
// 返回：固定不支持错误，不执行文件IO。
func (p *publicationState) finish() error {
	return nil
}
