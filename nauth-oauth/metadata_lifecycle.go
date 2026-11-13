package oauth

import "context"

// Snapshot 业务作用：读取原发现来源的实际执行与关闭事实，不按受检文档内容改变来源身份。
// 参数说明: 无。
// 返回：共享远程责任域的饱和计数及状态；不代表发现结果持续有效，零值客户端拒绝。
func (c *MetadataClient) Snapshot() (RemoteKeySourceSnapshot, error) {
	if c == nil || c.state == nil {
		return RemoteKeySourceSnapshot{}, ErrMetadataClientInvalid
	}
	source := RemoteKeySource{state: c.state.source}
	return source.Snapshot()
}

// StopAdmission 业务作用：以纯内存门禁永久拒绝原发现来源的新请求，再由Wait承担实际排干。
// 参数说明: 无。
// 返回：不执行IO、不取消已受理发现，也不关闭全局日志或宿主证书池。
func (c *MetadataClient) StopAdmission() {
	if c == nil || c.state == nil {
		return
	}
	source := RemoteKeySource{state: c.state.source}
	source.StopAdmission()
}

// Wait 业务作用：停止原发现来源并等待实际网络、完整校验与同步日志退出，最后完成唯一关闭观测。
// 参数说明：
// - ctx：本次观察预算，超时不代表已受理TLS、Close或日志结束。
// 返回：真实排干后nil，观察超时可再次等待；原生关闭失败保持固定错误且不重新准入。
func (c *MetadataClient) Wait(ctx context.Context) error {
	if c == nil || c.state == nil || ctx == nil {
		return ErrMetadataClientInvalid
	}
	source := RemoteKeySource{state: c.state.source}
	return source.Wait(ctx)
}

// Close 业务作用：承担与Wait相同的原发现来源永久停止和排干责任。
// 参数说明：
// - ctx：独立关闭观察预算，不替代实际退出。
// 返回：原唯一关闭结局；不关闭任何远端服务或借用宿主资源。
func (c *MetadataClient) Close(ctx context.Context) error {
	return c.Wait(ctx)
}
