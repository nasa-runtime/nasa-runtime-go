package oauth

import "errors"

var ErrVerifierStopped = errors.New("oauth: verifier admission stopped")

// StopAdmission 业务作用：无IO地永久撤销同一原校验器停止域的新验证与后续交付资格，供宿主先保护再排干。
// 参数说明: 无。
// 返回：原句柄副本及此前结果的CheckRequestBinding均观察同一停止事实；不等待已执行密码学、不关闭来源或撤回历史Principal。
func (v *Verifier) StopAdmission() {
	if v == nil || v.state == nil || v.state.admission == nil {
		return
	}
	v.state.admission.Store(true)
}

// checkAdmission 业务作用：在实际验证入口及最终交付处复验原独立停止域，防止复制句柄越过不可逆撤权。
// 参数说明: 无。
// 返回：完整且未停止时nil，缺失域或永久停止固定拒绝；不取得轮换或网络权。
func (s *verifierState) checkAdmission() error {
	if s.admission == nil {
		return ErrPolicyInvalid
	}
	if s.admission.Load() {
		return ErrVerifierStopped
	}
	return nil
}
