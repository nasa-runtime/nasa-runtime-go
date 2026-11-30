package naweb

import "context"

type authCallbackResult[T any] struct {
	value     T
	err       error
	started   bool
	completed bool
}

// verify 取得同一 provider 的物理执行额度并等待原工作真实结束。
//
// 业务作用：同一来源跨多个路由共享上限，取消不能归还仍在实际执行的身份回调。
// 参数说明:
//   - ctx：本次原 HTTP 请求的总期限及取消树。
//   - input：当前已匹配路由的受限材料。
//
// 返回：已经真实交付的身份裁决或固定失败；日志退出前原名额仍由本次调用持有。
func (provider *authProviderState) verify(ctx context.Context, input AuthInput) authProviderResult {
	select {
	case provider.slots <- struct{}{}:
		defer func() {
			<-provider.slots
		}()
	default:
		// 当前名额代表实际回调及其诊断，满额时不能排队等待另一请求释放。
		provider.observe(ctx, 0)
		return authProviderResult{kind: AuthBackend}
	}
	call := awaitAuthCallback(ctx, func() (AuthOutcome, error) {
		return provider.call(ctx, input)
	})
	result := authProviderResult{kind: AuthBackend}
	switch {
	case !call.completed:
		result.abnormal = call.started
	case call.err != nil:
		result.kind = authProviderErrorKind(call.err)
	case call.value.decision == 0:
		result.kind = AuthPolicy
	default:
		result = authProviderResult{outcome: call.value}
	}
	switch {
	case result.abnormal:
		provider.observe(ctx, 2)
	case result.kind == AuthBackend || result.kind == AuthPolicy:
		provider.observe(ctx, 1)
	default:
		provider.observe(ctx, -1)
	}
	return result
}

// awaitAuthCallback 执行原身份回调并保留正常、异常和运行时退出的完整事实。
//
// 业务作用：只在原资格仍有效时开始验证，panic 和 Goexit 均通过实际 defer 收口为固定失败。
// 参数说明:
//   - ctx：当前请求可读取的原时间及取消信息。
//   - invoke：只持有当前固定输入的身份回调。
//
// 返回：原回调和全部 defer 真实退出后交付一次结果。
func awaitAuthCallback[T any](ctx context.Context, invoke func() (T, error)) authCallbackResult[T] {
	done := make(chan authCallbackResult[T], 1)
	go func() {
		var result authCallbackResult[T]
		defer func() {
			_ = recover()
			done <- result
		}()
		if authenticationContextEnded(ctx) {
			// 等待调度可能已经耗尽请求期限，旧请求不得启动新身份验证。
			return
		}
		result.started = true
		result.value, result.err = invoke()
		result.completed = true
	}()
	return <-done
}

// authProviderErrorKind 将外部错误归约为协议已知类型。
//
// 业务作用：不执行宿主 Error、Is 或 Unwrap，避免泄露凭据或接受伪造的稳定分类。
// 参数说明:
//   - err：当前 adapter 实际返回的非空错误。
//
// 返回：固定身份错误类型；非预期错误沿后端关闭处理。
func authProviderErrorKind(err error) AuthErrorKind {
	var kind AuthErrorKind
	switch failure := err.(type) {
	case AuthError:
		kind = failure.Kind
	case *AuthError:
		if failure != nil {
			kind = failure.Kind
		}
	}
	if kind >= AuthMissing && kind <= AuthPolicy {
		return kind
	}
	return AuthBackend
}

// observe 记录原身份来源的有限执行结局。
//
// 业务作用：真实容量、后端和异常三类独立限频，恢复只在后续收到完整候选时观察。
// 参数说明:
//   - ctx：本次原请求关联。
//   - category：负数代表完整返回，零至二是有限故障类别。
//
// 返回：完成本次诊断，不输出路由、凭据、原始错误或主体。
func (provider *authProviderState) observe(ctx context.Context, category int) {
	if category < 0 {
		for index := range provider.failures {
			if event := provider.failures[index].Recovery(); event.Emit {
				webLogger.InfoContext(ctx, "endpoint authentication provider returned a result",
					"operation", "endpoint_auth_recovered", "category", index,
					"suppressed", event.Suppressed, "event_sequence", event.Sequence)
			}
		}
		return
	}
	if event := provider.failures[category].Failure(); event.Emit {
		webLogger.ErrorContext(ctx, "endpoint authentication provider refused",
			"operation", "endpoint_auth_failure", "category", category,
			"suppressed", event.Suppressed, "event_sequence", event.Sequence)
	}
}
