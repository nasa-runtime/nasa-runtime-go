package naweb

import (
	"context"
	"net/http"
)

// AuthConditionRegistration 冻结从可信请求元数据收窄身份要求的回调。
type AuthConditionRegistration struct {
	ID            string
	Headers       []string
	MaxConcurrent int
	Evaluate      func(context.Context, AuthInput, AuthRequirement) (AuthRequirement, error)
}

type authRequirementCondition struct {
	headers  []string
	slots    chan struct{}
	evaluate func(context.Context, AuthInput, AuthRequirement) (AuthRequirement, error)
}

// requirement 在原路由的固定身份上限内裁决本次有效要求。
//
// 业务作用：条件单独持有有界真实执行名额；异常、失权或扩大身份要求时停止，不触发 provider。
// 参数说明:
//   - binding：当前已经过启动审核的原路由与提供方选择。
//   - request：提供同请求受限元数据与绝对期限的真实请求。
//
// 返回：仅可信且在原声明范围内的当前要求；其它情况返回有限身份失败。
func (condition *authRequirementCondition) requirement(binding *AuthBinding, request *http.Request) (AuthRequirement, AuthErrorKind) {
	input, ok := binding.authInput(request, condition.headers)
	if !ok {
		return 0, AuthPolicy
	}
	select {
	case condition.slots <- struct{}{}:
		defer func() {
			<-condition.slots
		}()
	default:
		// 现有条件仍在物理执行时拒绝新调用，不能为同一来源建立等待队列。
		return 0, AuthBackend
	}
	ctx := request.Context()
	declared := binding.route.Requirement
	result := awaitAuthCallback(ctx, func() (AuthRequirement, error) {
		return condition.evaluate(ctx, input, declared)
	})
	if authenticationContextEnded(ctx) || !result.completed {
		return 0, AuthBackend
	}
	if result.err != nil {
		return 0, authProviderErrorKind(result.err)
	}
	// 任何高于静态声明的要求都是配置越权，失败时不调用身份提供方。
	if result.value < AuthPublic || result.value > declared {
		return 0, AuthPolicy
	}
	return result.value, 0
}
