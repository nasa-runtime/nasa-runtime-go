package job

import (
	"encoding/base64"
	"errors"
	"log/slog"
	"strings"
)

const (
	DefaultPayloadBytes = 65536
	MaxPayloadBytes     = 16 << 20
)

var ErrPayload = errors.New("nadis/job: payload rejected")

type PayloadConfig struct {
	SchemaID string
	Codec    WireCodec
	Bytes    []byte
	MaxBytes int
}

type PayloadDescription struct {
	SchemaID string
	Codec    WireCodec
	Size     int
}

type Payload struct {
	state *payloadState
}

type payloadState struct {
	description PayloadDescription
	bytes       []byte
}

// NewPayload 业务作用：冻结显式Schema、线编码和业务原始字节，使后续合同检查与Base64使用同一份载荷。
// 参数说明：
// - config：原始字节与规范Schema；MaxBytes为零使用65536，正值最多16MiB，调用期间不得并发改写输入字节。
// 返回：独立不可变载荷；未知编码、非规范Schema、字节超量或JSON结构非法整体拒绝，RAW和Protobuf不解释内容。
func NewPayload(config PayloadConfig) (*Payload, error) {
	limit := config.MaxBytes
	if limit == 0 {
		limit = DefaultPayloadBytes
	}
	// 在复制或解析正文前限制分配，载荷不能借声明编码绕过同一个原始字节预算。
	if limit < 0 || limit > MaxPayloadBytes || len(config.Bytes) > limit {
		return nil, ErrPayload
	}
	if _, err := config.Codec.WireName(); err != nil {
		return nil, ErrPayload
	}
	schema, err := definitionSchema(config.SchemaID, "")
	if err != nil || schema == "" || schema != config.SchemaID {
		return nil, ErrPayload
	}
	body := append([]byte(nil), config.Bytes...)
	// JSON在形成可交付载荷前核对结构，避免重复键覆盖或动态类型材料进入后续业务绑定。
	if config.Codec == WireCodecJSON {
		if err := ValidateJSONPayload(body); err != nil {
			return nil, err
		}
	}
	return &Payload{
		state: &payloadState{
			description: PayloadDescription{
				SchemaID: strings.Clone(schema),
				Codec:    config.Codec,
				Size:     len(body),
			},
			bytes: body,
		},
	}, nil
}

// Description 业务作用：显式交付载荷的合同与大小，供调用方核对已冻结的Schema和编码，不隐式读取正文。
// 参数说明: 无。
// 返回：独立描述；空或零载荷拒绝，不证明业务Schema或运行权限成立。
func (p *Payload) Description() (PayloadDescription, error) {
	if p == nil || p.state == nil {
		return PayloadDescription{}, ErrPayload
	}
	return p.state.description, nil
}

// Bytes 业务作用：交付业务原始字节副本，使解码或外部修改不能改变正在交付的载荷。
// 参数说明: 无。
// 返回：独立正文副本；空或零载荷拒绝，不执行Schema绑定或类型推断。
func (p *Payload) Bytes() ([]byte, error) {
	if p == nil || p.state == nil {
		return nil, ErrPayload
	}
	return append([]byte(nil), p.state.bytes...), nil
}

// Base64 业务作用：以共享标准Base64外层表示冻结的原始字节，供持久记录或派发参数使用。
// 参数说明: 无。
// 返回：使用标准字母表和必需填充的完整文本；空或零载荷拒绝，不创建消息或选择JSON字段封装。
func (p *Payload) Base64() (string, error) {
	if p == nil || p.state == nil {
		return "", ErrPayload
	}
	return base64.StdEncoding.EncodeToString(p.state.bytes), nil
}

// ValidatePayload 业务作用：在原不可变定义内精确核对载荷Schema与允许编码，阻止不兼容材料进入后续提交。
// 参数说明：
// - payload：通过NewPayload形成的稳定原始字节及显式合同。
// 返回：Schema逐字节相同且编码在定义集合中时成功；空定义或空载荷及合同不符拒绝，不证明远端定义已登记或当前允许执行。
func (d *Definition) ValidatePayload(payload *Payload) error {
	if d == nil || d.state == nil {
		return ErrDefinition
	}
	if payload == nil || payload.state == nil {
		return ErrPayload
	}
	description := &d.state.description
	declaration := &payload.state.description
	// Schema不做裁剪或大小写转换；缺少精确合同不能因正文恰好可解析而放行。
	if description.SchemaID != declaration.SchemaID {
		return ErrPayload
	}
	for _, codec := range description.Codecs {
		if codec == declaration.Codec {
			return nil
		}
	}
	return ErrPayload
}

// String 业务作用：普通展示不展开载荷正文、Schema或内容摘要。
// 参数说明: 无。
// 返回：固定类型摘要。
func (p Payload) String() string {
	return "job.Payload"
}

// GoString 业务作用：详细格式化保持载荷材料不可见。
// 参数说明: 无。
// 返回：固定类型摘要。
func (p Payload) GoString() string {
	return p.String()
}

// LogValue 业务作用：结构日志不隐式读取载荷正文或Schema。
// 参数说明: 无。
// 返回：固定类型摘要，不触发解码或业务调用。
func (p Payload) LogValue() slog.Value {
	return slog.StringValue(p.String())
}
