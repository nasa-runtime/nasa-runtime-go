package nabase

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

var (
	// ErrByteSizeInvalid 表示容量文本、数字范围、单位或配置值类型无效。
	ErrByteSizeInvalid = errors.New("nabase: invalid byte size")
	// ErrByteSizeOverflow 表示合法数字换算单位后超过无符号字节范围。
	ErrByteSizeOverflow = errors.New("nabase: byte size overflow")
)

// ByteSize 保存非负字节数，零值表示零字节。
type ByteSize uint64

// Bytes 业务作用：提供实际字节数，供调用方检查容量或分配额度。
// 参数说明: 无。
// 返回：原始无符号字节数。
func (size ByteSize) Bytes() uint64 {
	return uint64(size)
}

// ParseByteSize 业务作用：把配置中的十进制整数和可选单位转换为确切字节数。
// 参数说明：
// - input：非负十进制全文，可带 B、KB、KiB、MB、MiB、GB 或 GiB，单位按 ASCII 忽略大小写。
// 返回：按 1024 倍数换算后的容量。数字或单位无效返回 ErrByteSizeInvalid，换算越界返回 ErrByteSizeOverflow。
func ParseByteSize(input string) (ByteSize, error) {
	input = strings.TrimSpace(input)
	split := strings.IndexFunc(input, func(ch rune) bool {
		return ch < '0' || ch > '9'
	})
	if split < 0 {
		split = len(input)
	}
	number, err := strconv.ParseUint(input[:split], 10, 64)
	if err != nil {
		return 0, ErrByteSizeInvalid
	}
	unit := strings.TrimSpace(input[split:])
	if len(unit) > 3 {
		return 0, ErrByteSizeInvalid
	}
	unit = strings.Map(func(ch rune) rune {
		if ch >= 'a' && ch <= 'z' {
			return 'A' + ch - 'a'
		}
		return ch
	}, unit)
	var scale uint64
	switch unit {
	case "", "B":
		scale = 1
	case "KB", "KIB":
		scale = 1 << 10
	case "MB", "MIB":
		scale = 1 << 20
	case "GB", "GIB":
		scale = 1 << 30
	default:
		return 0, ErrByteSizeInvalid
	}
	// 先检查乘法门限，禁止溢出回绕成比配置更小的业务额度。
	if number > math.MaxUint64/scale {
		return 0, ErrByteSizeOverflow
	}
	return ByteSize(number * scale), nil
}

// UnmarshalJSON 业务作用：从 JSON 的无符号整数或容量字符串载入配置，保留完整精度。
// 参数说明：
// - source：当前 JSON 值的编码正文。
// 返回：完整解析后更新接收者。无效值或换算溢出时保留原容量。
func (size *ByteSize) UnmarshalJSON(source []byte) error {
	source = bytes.Trim(source, " \t\n\r")
	if size == nil || len(source) == 0 {
		return ErrByteSizeInvalid
	}
	if source[0] == '"' {
		var text string
		if err := json.Unmarshal(source, &text); err != nil {
			return ErrByteSizeInvalid
		}
		candidate, err := ParseByteSize(text)
		if err != nil {
			return err
		}
		*size = candidate
		return nil
	}
	if source[0] < '0' || source[0] > '9' {
		return ErrByteSizeInvalid
	}
	var number uint64
	if err := json.Unmarshal(source, &number); err != nil {
		return ErrByteSizeInvalid
	}
	*size = ByteSize(number)
	return nil
}

// UnmarshalYAML 业务作用：按有符号 YAML 整数及容量字符串两种配置形式载入确切字节数。
// 参数说明：
// - source：解码器交付的标量节点，或宿主解析后交付的确切标量节点。
// 返回：整数非负或容量字符串合法时提交。非法标量、节点类型或溢出时保留原容量。
func (size *ByteSize) UnmarshalYAML(source *yaml.Node) error {
	if size == nil || source == nil || source.Kind != yaml.ScalarNode {
		return ErrByteSizeInvalid
	}
	tag := source.ShortTag()
	switch {
	case tag == "!!str":
		candidate, err := ParseByteSize(source.Value)
		if err != nil {
			return err
		}
		*size = candidate
		return nil
	case tag == "!!int" || tag == "!!float" && source.Style == 0:
		// 隐式标量 018 解析为十进制整数。只按整数语法读取原文，避免采用解码器的浮点近似值。
		text, base := source.Value, 10
		if source.Style&yaml.TaggedStyle == 0 {
			if after, found := strings.CutPrefix(text, "0x"); found {
				text, base = after, 16
			} else if after, found := strings.CutPrefix(text, "0o"); found {
				text, base = after, 8
			}
		}
		integer, err := strconv.ParseInt(text, base, 64)
		if err != nil || integer < 0 {
			return ErrByteSizeInvalid
		}
		*size = ByteSize(integer)
		return nil
	default:
		return ErrByteSizeInvalid
	}
}
