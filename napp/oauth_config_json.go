package napp

import (
	"context"
	"encoding/json"
	"strconv"

	oauth "nasa/nauth-oauth"
)

type oauthKeyEncoder struct {
	ctx   context.Context
	body  []byte
	nodes int
}

// encodeOAuthKeys 业务作用：在固定字节、节点和深度预算内编码同源内联JWKS，不调用任意宿主序列化方法。
// 参数说明：
// - ctx：原配置准备预算。
// - value：原Resolution的独立原生对象，未知字段同样完整计费。
// 返回：完整JSON供原严格公钥解析器校验；超额或取消无部分交付，不先分配整个候选的无界编码缓冲。
func encodeOAuthKeys(ctx context.Context, value any) ([]byte, error) {
	if _, ok := value.(map[string]any); !ok {
		return nil, ErrOAuthConfigInvalid
	}
	encoder := oauthKeyEncoder{ctx: ctx}
	if err := encoder.value(value, 0); err != nil {
		return nil, err
	}
	return encoder.body, nil
}

// write 业务作用：每个确定编码片段追加前消耗原总字节额度，避免未知字段或转义绕过完整正文上限。
// 参数说明：
// - body：本次原生片段，不保存原外部引用。
// 返回：追加成功或固定容量错误，输出始终不超过MaxJWKSBytes。
func (e *oauthKeyEncoder) write(body []byte) error {
	if len(body) > oauth.MaxJWKSBytes-len(e.body) {
		return ErrOAuthConfigCapacity
	}
	e.body = append(e.body, body...)
	return nil
}

// quote 业务作用：在转义前限制原字符串规模，再把JSON实际转义字节计入同一剩余额度。
// 参数说明：
// - value：原生UTF8字符串或对象键，不执行接口格式化。
// 返回：完整引号文本已编码；单段临时编码也受同一固定字节上限的有限转义倍数约束。
func (e *oauthKeyEncoder) quote(value string) error {
	remaining := oauth.MaxJWKSBytes - len(e.body)
	if remaining < 2 || len(value) > remaining-2 {
		return ErrOAuthConfigCapacity
	}
	body, err := json.Marshal(value)
	if err != nil {
		return ErrOAuthConfigInvalid
	}
	return e.write(body)
}

// value 业务作用：递归编码已求值原生节点，在访问子树前限制累计节点和深度，保留null与数值类型。
// 参数说明：
// - value：当前原生节点，不允许宿主对象或自定义Marshaler。
// - depth：根为零的结构层级，最大32。
// 返回：整节点编码成功；任何未知类型、节点/深度/字节或取消失败终止整份候选。
func (e *oauthKeyEncoder) value(value any, depth int) error {
	if err := oauthConfigContext(e.ctx); err != nil {
		return err
	}
	if depth > 32 || e.nodes >= 16384 {
		return ErrOAuthConfigCapacity
	}
	e.nodes++
	switch current := value.(type) {
	case map[string]any:
		if len(current) > 16384-e.nodes {
			return ErrOAuthConfigCapacity
		}
		if err := e.write([]byte("{")); err != nil {
			return err
		}
		first := true
		for key, child := range current {
			if !first {
				if err := e.write([]byte(",")); err != nil {
					return err
				}
			}
			first = false
			if err := e.quote(key); err != nil {
				return err
			}
			if err := e.write([]byte(":")); err != nil {
				return err
			}
			if err := e.value(child, depth+1); err != nil {
				return err
			}
		}
		return e.write([]byte("}"))
	case []any:
		if len(current) > 16384-e.nodes {
			return ErrOAuthConfigCapacity
		}
		if err := e.write([]byte("[")); err != nil {
			return err
		}
		for index, child := range current {
			if index != 0 {
				if err := e.write([]byte(",")); err != nil {
					return err
				}
			}
			if err := e.value(child, depth+1); err != nil {
				return err
			}
		}
		return e.write([]byte("]"))
	case string:
		return e.quote(current)
	case int64:
		return e.write([]byte(strconv.FormatInt(current, 10)))
	case uint64:
		return e.write([]byte(strconv.FormatUint(current, 10)))
	case float64:
		body, err := json.Marshal(current)
		if err != nil {
			return ErrOAuthConfigInvalid
		}
		return e.write(body)
	case bool:
		return e.write([]byte(strconv.FormatBool(current)))
	case nil:
		return e.write([]byte("null"))
	default:
		return ErrOAuthConfigInvalid
	}
}
