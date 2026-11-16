package httpclient

import (
	"context"
	"net/url"
	"unicode/utf8"
)

// PostForm 业务作用：以有限URL编码提交POST表单，复用普通和注册发现调用的统一发送与状态规则。
// 参数说明：
// - ctx：包含表单校验与编码的总调用父上下文。
// - client：明确选定的共享客户端。
// - config：POST目标、查询及请求头，Body必须为空，Content-Type只能为application/x-www-form-urlencoded。
// - fields：最多128键及256值的UTF-8表单，调用返回前不得并发修改；重复值顺序保留。
// - options：本次独立状态裁决。
// 返回：完整原始响应；编码前验证最终字节预算，超限或取消不发送，不隐式重试。
func PostForm(ctx context.Context, client *Client, config RequestConfig, fields url.Values, options CallOptions) (*Response, error) {
	return client.execute(ctx, callPlan{
		status: options.Status,
		prepare: func(ctx context.Context, limit int) (*Request, error) {
			request, err := preparePost(config, "application/x-www-form-urlencoded")
			if err != nil {
				return nil, err
			}
			if len(fields) > MaxQueryFields {
				return nil, ErrEncode
			}
			remaining, count := limit, 0
			for key, values := range fields {
				if len(values) > MaxQueryValues-count {
					return nil, ErrEncode
				}
				for _, value := range values {
					if count > 0 {
						remaining--
					}
					remaining--
					var ok bool
					remaining, ok = encodedBudget(key, remaining)
					if !ok {
						return nil, ErrEncode
					}
					remaining, ok = encodedBudget(value, remaining)
					if !ok {
						return nil, ErrEncode
					}
					count++
				}
			}
			if err := ctx.Err(); err != nil {
				return nil, newCallError(ErrContext, err)
			}
			request.state.body = []byte(fields.Encode())
			return request, nil
		},
	})
}

// encodedBudget 业务作用：在分配转义结果前确认表单UTF-8字节和最终发送容量，防止多字节转义扩大输入预算。
// 参数说明：
// - value：一个表单键或值。
// - remaining：计入键值分隔符后的剩余编码字节。
// 返回：扣减后的预算及是否可编码；无效UTF-8或超限拒绝，不构造转义字符串。
func encodedBudget(value string, remaining int) (int, bool) {
	if remaining < 0 || len(value) > remaining || !utf8.ValidString(value) {
		return remaining, false
	}
	for index := 0; index < len(value); index++ {
		actual := value[index]
		width := 3
		if actual >= 'a' && actual <= 'z' || actual >= 'A' && actual <= 'Z' || actual >= '0' && actual <= '9' || actual == '-' || actual == '_' || actual == '.' || actual == '~' || actual == ' ' {
			width = 1
		}
		if width > remaining {
			return remaining, false
		}
		remaining -= width
	}
	return remaining, true
}
