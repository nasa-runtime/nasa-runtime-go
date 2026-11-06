// Package nasecret 提供有界有序分片解码、混合Reader/固定根文件/显式provider来源、Vault/OpenBao KV v2读取、私有敏感字节容器、同代材料快照、受管读取作用域与显式参与者批次轮换。
// 来源根授权、进程环境、普通配置脱敏、消费者适配和旧代资源退役由宿主显式安排。
package nasecret

import (
	"context"
	"encoding/base64"
	"encoding/hex"
)

const (
	// MaxFragments 限制单个材料的有序分片数，不含任何外部来源读取权限。
	MaxFragments = 32
	// MaxBytes 是最终材料的硬字节上限，宿主应通过MaxBytes选项进一步收紧。
	MaxBytes = 16 << 20
)

// Encoding 声明完整拼接之后执行的唯一一次解码方式。
type Encoding uint8

const (
	// Raw 保留分片的原始字节顺序，不要求材料为UTF-8。
	Raw Encoding = iota
	// Base64AfterConcat 使用带标准padding的严格Base64，不接受CR/LF、空白或非零尾部填充位。
	Base64AfterConcat
	// HexAfterConcat 接受大小写十六进制，拒绝空白、前缀和奇数位。
	HexAfterConcat
)

// DecodeOptions 只保存材料身份和解码约束，不包含敏感正文或来源定位符。
type DecodeOptions struct {
	// ID 是最多128字节的ASCII斜杠分段标识，每段仅允许字母、数字、-、_和.，拒绝空段及单独.或..。
	ID string
	// Encoding 在全部分片按声明顺序拼接后执行，零值Raw。
	Encoding Encoding
	// MaxBytes 必须在1至16MiB内，约束最终非空材料并反推编码输入预算。
	MaxBytes int
}

// DecodeFragments 业务作用：先按声明顺序拼接授权后的内存分片，再一次性解码并交付独立敏感材料。
// 参数说明：
// - ctx：分片预检、分块复制、解码前后及交付边界的取消与期限，不抢占同步解码或日志。
// - options：固定身份、编码及非空结果字节上限，零MaxBytes无效。
// - fragments：最多32份有序原始字节，整个调用期间保持稳定；不trim、不补换行、不修改宿主输入。
// 返回：成功返回私有材料容器；拒绝、取消或异常退出清除本调用未交付的缓冲，错误和日志不包含材料正文。
func DecodeFragments(ctx context.Context, options DecodeOptions, fragments [][]byte) (result *SecretBytes, err error) {
	var concat, decoded []byte
	normal := false
	delivered := false
	defer func() {
		erase(concat)
		concat = nil
		if !normal || err != nil {
			erase(decoded)
			decoded = nil
		}
		defer func() {
			if !delivered {
				erase(decoded)
				if result != nil {
					result.destroyMaterial()
				}
			}
		}()
		observeDecode(result, err, normal)
		delivered = normal && err == nil && result != nil
	}()
	if ctx == nil {
		normal = true
		return nil, secretError(options.ID, InvalidContext)
	}
	if err := ctx.Err(); err != nil {
		normal = true
		return nil, err
	}
	limit, err := inputLimit(options, len(fragments))
	if err != nil {
		normal = true
		return nil, err
	}
	if len(fragments) == 0 {
		normal = true
		return nil, secretError(options.ID, NoFragments)
	}
	total := 0
	for _, fragment := range fragments {
		if err := ctx.Err(); err != nil {
			normal = true
			return nil, err
		}
		// 复制之前按剩余额度判断，既不先聚合超大输入，也不允许长度相加溢出。
		if len(fragment) > limit-total {
			normal = true
			return nil, secretError(options.ID, InputTooLarge)
		}
		total += len(fragment)
	}
	concat = make([]byte, total)
	position := 0
	for _, fragment := range fragments {
		for len(fragment) != 0 {
			if err := ctx.Err(); err != nil {
				normal = true
				return nil, err
			}
			size := min(len(fragment), 4096)
			copy(concat[position:position+size], fragment[:size])
			position += size
			fragment = fragment[size:]
		}
	}
	if err := ctx.Err(); err != nil {
		normal = true
		return nil, err
	}
	decoded, err = decodeMaterial(options, concat)
	if err != nil {
		normal = true
		return nil, err
	}
	if options.Encoding == Raw {
		// 原始编码直接移交私有拼接存储，不能在成功返回时把已移交材料清除。
		concat = nil
	}
	if err := ctx.Err(); err != nil {
		normal = true
		return nil, err
	}
	if len(decoded) == 0 {
		normal = true
		return nil, secretError(options.ID, Empty)
	}
	if len(decoded) > options.MaxBytes {
		normal = true
		return nil, secretError(options.ID, TooLarge)
	}
	result = &SecretBytes{state: &secretState{data: decoded}}
	normal = true
	return result, nil
}

// inputLimit 业务作用：从最终材料上限反推编码输入额度，在正文复制前拒绝无效身份或无界规格。
// 参数说明：
// - options：宿主给定的身份、编码及结果预算。
// - fragments：声明的分片数量，超过32先拒绝。
// 返回：Raw为max，Base64为4*ceil(max/3)，Hex为2*max；参数无效时返回固定分类。
func inputLimit(options DecodeOptions, fragments int) (int, error) {
	if !validSecretID(options.ID) {
		return 0, secretError(options.ID, InvalidID)
	}
	if fragments > MaxFragments {
		return 0, secretError(options.ID, TooManyFragments)
	}
	if options.MaxBytes <= 0 || options.MaxBytes > MaxBytes {
		return 0, secretError(options.ID, InvalidLimit)
	}
	switch options.Encoding {
	case Raw:
		return options.MaxBytes, nil
	case Base64AfterConcat:
		return 4 * ((options.MaxBytes + 2) / 3), nil
	case HexAfterConcat:
		return 2 * options.MaxBytes, nil
	default:
		return 0, secretError(options.ID, InvalidEncoding)
	}
}

// decodeMaterial 业务作用：对完整有界输入执行一次标准解码，失败时仍把部分输出交给调用者清除。
// 参数说明：
// - options：已经验证的固定编码与身份。
// - concat：已经完整拼接的私有字节，不再执行分片级解码。
// 返回：Raw沿用私有输入；其它编码返回独立缓冲，失败时缓冲和固定错误同时返回，不泄漏底层错误位置或正文。
func decodeMaterial(options DecodeOptions, concat []byte) ([]byte, error) {
	if options.Encoding == Raw {
		return concat, nil
	}
	if options.Encoding == Base64AfterConcat {
		// Go标准解码会忽略CR/LF；材料合同不允许隐藏的换行规范化，必须在调用解码器之前拒绝。
		for _, value := range concat {
			if value == '\r' || value == '\n' {
				return nil, secretError(options.ID, DecodeFailed)
			}
		}
		decoder := base64.StdEncoding.Strict()
		buffer := make([]byte, decoder.DecodedLen(len(concat)))
		size, err := decoder.Decode(buffer, concat)
		if err != nil {
			return buffer, secretError(options.ID, DecodeFailed)
		}
		return buffer[:size], nil
	}
	buffer := make([]byte, hex.DecodedLen(len(concat)))
	size, err := hex.Decode(buffer, concat)
	if err != nil {
		return buffer, secretError(options.ID, DecodeFailed)
	}
	return buffer[:size], nil
}
