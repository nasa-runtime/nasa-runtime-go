package oauth

import (
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"sync/atomic"
	"time"
)

var ErrTokenRequestBinding = errors.New("oauth: verified token request binding rejected")

type tokenRequestBinding struct {
	admission  *atomic.Bool
	stopSignal <-chan struct{}
	digest     [sha256.Size]byte
	checkedAt  time.Time
	leeway     uint64
	fresh      *freshKeyRegistryState
	observedAt time.Time
	expiresAt  time.Time
}

// newTokenRequestBinding 业务作用：为成功验证结果保存输入与时刻的私有摘要及原有期资格，不保留原token或旧公钥集合。
// 参数说明：
// - token：已通过完整签名和策略验证的原输入。
// - checkedAt：该次明确token业务验证时刻。
// - verifier：原不可变策略及可选有期域。
// - evidence：实际验签所用的原有期帧，静态或普通登记域为nil。
// 返回：不可变交付证据；只有摘要、原时间与轻量有期引用，不提供来源修改或网络权。
func newTokenRequestBinding(token string, checkedAt time.Time, verifier *verifierState, evidence *freshKeyFrame) *tokenRequestBinding {
	binding := &tokenRequestBinding{
		admission:  verifier.admission,
		stopSignal: verifier.stopSignal,
		digest:     sha256.Sum256([]byte(token)),
		checkedAt:  checkedAt,
		leeway:     verifier.leeway,
		fresh:      verifier.fresh,
	}
	if evidence != nil {
		binding.observedAt, binding.expiresAt = evidence.observedAt, evidence.expiresAt
	}
	return binding
}

// CheckRequestBinding 业务作用：让跨层认证交付复验原输入、原验证时刻、真实经过时间和原有期资格，拒绝旧事实替代当前验证。
// 参数说明：
// - token：本次认证交付的完整原输入，只用于有界摘要比较，不重新验签或读取未知claims。
// - verifiedAt：本次调用provider前取得的原time.Now时刻，必须保留单调信息且与原验证时刻相等。
// 返回：输入与原时刻匹配、按真实经过时间推进后token仍有效且原有期资格未失效才nil；不改变历史Principal或Provenance。
func (t *VerifiedToken) CheckRequestBinding(token string, verifiedAt time.Time) error {
	if t == nil || t.state == nil || t.state.binding == nil {
		return ErrTokenRequestBinding
	}
	binding := t.state.binding
	if err := binding.matches(token, verifiedAt); err != nil {
		return err
	}
	return binding.checkDelivery(verifiedAt, t.state.times, time.Now())
}

// matches 业务作用：在读取交付时钟之前完整匹配原token摘要与原验证时刻，输入检查耗时也不能延长交付资格。
// 参数说明：
// - token：当前完整输入，超额先拒绝再计算摘要。
// - verifiedAt：当前调用最初传给provider的原单调时刻。
// 返回：同一原文及原时刻才nil，不输出摘要或token、不读取时钟或执行外部回调。
func (b *tokenRequestBinding) matches(token string, verifiedAt time.Time) error {
	if len(token) > MaxTokenBytes || verifiedAt == verifiedAt.Round(0) || !b.checkedAt.Equal(verifiedAt) {
		return ErrTokenRequestBinding
	}
	digest := sha256.Sum256([]byte(token))
	if subtle.ConstantTimeCompare(digest[:], b.digest[:]) != 1 {
		return ErrTokenRequestBinding
	}
	return nil
}

// checkDelivery 业务作用：在输入匹配结束后用原单调锚点推进业务时间，拒绝停顿或墙钟回退延长token与公钥资格。
// 参数说明：
// - verifiedAt：已经匹配原验证时刻的调用单调锚点。
// - claims：原签名已确认的整数时间声明。
// - now：组件在输入检查完成后取得的真实交付时刻。
// 返回：固定绑定、时间或有期错误，不执行密码学、网络或外部回调。
func (b *tokenRequestBinding) checkDelivery(verifiedAt time.Time, claims TokenTimes, now time.Time) error {
	// 只保留轻量停止域，不保留旧公钥帧；宿主停止后，已经完成验签的旧事实也不能穿过后续日志交付。
	if b.admission == nil || verificationAdmissionStopped(b.admission, b.stopSignal) {
		return ErrVerifierStopped
	}
	if now.Before(verifiedAt) {
		return ErrTokenRequestBinding
	}
	// 使用原业务时钟加真实单调经过时间，墙钟回退和延迟交付都不能把旧验证结果重新续期。
	delivery := b.checkedAt.Add(now.Sub(verifiedAt))
	seconds := uint64(0)
	if value := delivery.Unix(); value > 0 {
		seconds = uint64(value)
	}
	if seconds >= saturatingSeconds(claims.ExpiresAt, b.leeway) {
		return ErrExpired
	}
	if claims.HasNotBefore && saturatingSeconds(seconds, b.leeway) < claims.NotBefore {
		return ErrNotYetValid
	}
	if claims.HasIssuedAt && saturatingSeconds(seconds, b.leeway) < claims.IssuedAt {
		return ErrIssuedInFuture
	}
	if b.fresh != nil {
		current := b.fresh.current.Load()
		if current == nil {
			return ErrFreshKeyRegistryInvalid
		}
		// 当前停止不能由旧验证结果越过；后来新公钥的取得时刻也不能延长该结果所用的原资格。
		if current.stopped {
			return ErrFreshKeysStopped
		}
		if b.observedAt.IsZero() || now.Before(b.observedAt) || !now.Before(b.expiresAt) {
			return ErrFreshKeysStale
		}
	}
	return nil
}
