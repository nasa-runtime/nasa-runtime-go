package oauth

import (
	"errors"
	"sync/atomic"
)

var ErrVerifierStopped = errors.New("oauth: verifier admission stopped")

// WithStopSignal 业务作用：把同一原校验器的交付资格额外绑定宿主固定停止通知，不等待组件回调或日志执行。
// 参数说明：
// - stopped：宿主明确拥有且只会永久关闭的原生命周期通知，nil或已经绑定其它通知的校验器拒绝。
// 返回：共享原公钥、策略和本地停止域的独立绑定句柄；原通知已关闭时拒绝，不创建任务、不执行宿主回调或取得来源关闭权。
func (v *Verifier) WithStopSignal(stopped <-chan struct{}) (*Verifier, error) {
	if v == nil || v.state == nil || stopped == nil || v.state.stopSignal != nil {
		return nil, ErrPolicyInvalid
	}
	if err := v.Validate(); err != nil {
		return nil, err
	}
	state := *v.state
	state.stopSignal = stopped
	if err := state.checkAdmission(); err != nil {
		return nil, err
	}
	return &Verifier{state: &state}, nil
}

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
	if verificationAdmissionStopped(s.admission, s.stopSignal) {
		return ErrVerifierStopped
	}
	return nil
}

// verificationAdmissionStopped 业务作用：以纯内存读取复验并锁定原停止事实，关闭日志或组件回调不能延迟撤权。
// 参数说明：
// - admission：同一原校验器共享的永久停止位。
// - signal：原构造绑定的固定通知，nil表示未配置宿主停止约束。
// 返回：已经停止或收到通知时永久true，其它情况立即false；异常发送通知值也不能让该域随后重新开放，不派生任务。
func verificationAdmissionStopped(admission *atomic.Bool, signal <-chan struct{}) bool {
	if admission.Load() {
		return true
	}
	select {
	case <-signal:
		admission.Store(true)
		return true
	default:
		return false
	}
}
