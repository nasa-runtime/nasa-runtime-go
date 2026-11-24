package nafka

import (
	"bytes"
	"encoding/json"
	"reflect"
	"slices"

	wirejson "github.com/go-json-experiment/json"
)

// DecodeJSON 业务作用：在固定 JSON 路由中解码 Kafka 正文，隔离原始记录并保留删除标记语义。
// 参数说明：
// - route：从当前 Kafka 记录校验出的线路声明。
// - body：Kafka value 的原始字节；nil 是删除标记。
// 返回：完整业务值或脱敏的分类错误。JSON null 可交给指针、接口和原始 JSON 值，Kafka null 返回 ErrTombstone。
func DecodeJSON[T any](route WireRoute, body []byte) (T, error) {
	var zero T
	if err := route.Validate(PayloadFormat{Kind: PayloadJSON}); err != nil {
		return zero, err
	}
	if body == nil {
		return zero, ErrTombstone
	}
	if bytes.Equal(bytes.Trim(body, " \t\n\r"), []byte("null")) {
		target := reflect.TypeFor[T]()
		// 普通 DTO 必须有实际 JSON 值，避免类型零值被误当成已收到的业务对象。
		if target.Kind() != reflect.Pointer && target.Kind() != reflect.Interface && target != reflect.TypeFor[json.RawMessage]() {
			return zero, ErrPayloadDecoding
		}
	}
	var decoded T
	// 自定义 JSON 解码器也只能接触正文副本，以保留失败处理需要的原始字节。
	if err := wirejson.Unmarshal(slices.Clone(body), &decoded); err != nil {
		return zero, ErrPayloadDecoding
	}
	return decoded, nil
}

// DecodeRaw 业务作用：核对原始字节路由后，保留 Kafka null、空和二进制正文。
// 参数说明：
// - route：从当前 Kafka 记录校验出的线路声明。
// - body：原始 value，允许 nil 或任意字节。
// 返回：独立的原字节副本，声明与 raw 不符时返回 ErrPayloadFormat。
func DecodeRaw(route WireRoute, body []byte) ([]byte, error) {
	if err := route.Validate(PayloadFormat{Kind: PayloadRaw}); err != nil {
		return nil, err
	}
	return slices.Clone(body), nil
}
