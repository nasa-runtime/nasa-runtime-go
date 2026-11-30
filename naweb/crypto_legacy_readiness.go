package naweb

import "time"

// CheckActiveKey 读取旧 AES 当前轮换代的密钥就绪证据。
//
// 业务作用：与实际选键共用有效期和剩余次数，定时探测不消耗旧客户端的密码额度。
// 参数说明: 无。
// 返回：当前候选仍可使用时为 nil，目录失效或密钥不可用时返回固定错误。
func (runtime *LegacyAESRuntime) CheckActiveKey() error {
	if runtime == nil {
		return ErrLegacyCryptoConfig
	}
	return runtime.state.checkActiveKey()
}

// CheckActiveKey 读取已明确启用的旧 RSA 或 RSA_AES 密钥就绪证据。
//
// 业务作用：关闭或过期的候选不能证明该历史端点仍可服务，探测不执行实际私钥操作。
// 参数说明: 无。
// 返回：当前候选仍可使用时为 nil，目录失效或密钥不可用时返回固定错误。
func (runtime *LegacyRSARuntime) CheckActiveKey() error {
	if runtime == nil {
		return ErrLegacyCryptoConfig
	}
	return runtime.state.checkActiveKey()
}

// checkActiveKey 按一次原子快照检查历史协议当前活动密钥。
//
// 业务作用：共享轮换代和额度语义，已经接纳的请求仍由原快照处理。
// 参数说明: 无。
// 返回：当前可用于新请求时为 nil，缺少有效证明时拒绝。
func (state *legacyCryptoRuntimeState) checkActiveKey() error {
	if state == nil {
		return ErrLegacyCryptoConfig
	}
	snapshot := state.snapshot.Load()
	if snapshot == nil || !snapshot.protocol.active.availableAt(time.Now()) {
		return ErrLegacyCryptoKey
	}
	return nil
}
