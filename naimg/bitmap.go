package naimg

import (
	"bytes"
	"encoding/binary"
	"image"
)

// encodeBitmap 业务作用：用带明确颜色掩码的 BMP 文件头保存透明度，避免读取方把第四字节视为填充。
// 参数说明：
// - img：已检查输出预算的直通 RGBA 像素。
// 返回：自顶向下存储、含独立透明通道的单帧 BMP。
func encodeBitmap(img *image.NRGBA) []byte {
	const offset = 14 + 108
	data := make([]byte, offset+len(img.Pix))
	le := binary.LittleEndian
	copy(data, "BM")
	le.PutUint32(data[2:], uint32(len(data)))
	le.PutUint32(data[10:], offset)
	le.PutUint32(data[14:], 108)
	le.PutUint32(data[18:], uint32(img.Rect.Dx()))
	le.PutUint32(data[22:], uint32(-img.Rect.Dy()))
	le.PutUint16(data[26:], 1)
	le.PutUint16(data[28:], 32)
	le.PutUint32(data[30:], 3)
	le.PutUint32(data[34:], uint32(len(img.Pix)))
	le.PutUint32(data[54:], 0xff0000)
	le.PutUint32(data[58:], 0xff00)
	le.PutUint32(data[62:], 0xff)
	le.PutUint32(data[66:], 0xff000000)
	le.PutUint32(data[70:], 0x73524742)
	writeBGRA(data[offset:], img.Pix)
	return data
}

// writeBGRA 业务作用：在 BMP 和 TGA 使用的蓝色优先布局中保留未预乘的四通道值。
// 参数说明：
// - dst：对应文件头之后的等长像素区。
// - src：整帧按行连续的直通 RGBA 字节。
// 返回：覆盖目标像素区，原像素不变。
func writeBGRA(dst, src []byte) {
	for i := 0; i < len(src); i += 4 {
		dst[i], dst[i+1], dst[i+2], dst[i+3] = src[i+2], src[i+1], src[i], src[i+3]
	}
}

// explicitTIFFAlpha 业务作用：为单帧、无额外样本声明的四通道 RGB TIFF 补充直通透明度语义。
// 参数说明：
// - data：已受输入字节预算限制的编码正文。
// 返回：匹配时生成独立目录副本，已有通道声明或其它布局交由原解码器判定。
func explicitTIFFAlpha(data []byte) []byte {
	if len(data) < 8 || !bytes.HasPrefix(data, []byte("II*\x00")) {
		return data
	}
	le := binary.LittleEndian
	start := int(le.Uint32(data[4:]))
	if start < 8 || start > len(data)-6 {
		return data
	}
	count := int(le.Uint16(data[start:]))
	if count >= 65535 || count > (len(data)-start-6)/12 {
		return data
	}
	end := start + 2 + count*12
	// 限于目录在末尾、没有后继帧的布局，防止移动其它页面或条带数据。
	if end+4 != len(data) || le.Uint32(data[end:]) != 0 {
		return data
	}
	rgb, four, bits := false, false, false
	insert := end
	for i := start + 2; i < end; i += 12 {
		tag := le.Uint16(data[i:])
		kind := le.Uint16(data[i+2:])
		size := le.Uint32(data[i+4:])
		value := le.Uint32(data[i+8:])
		switch tag {
		case 258:
			bits = kind == 3 && size == 4
		case 262:
			rgb = kind == 3 && size == 1 && value == 2
		case 277:
			four = kind == 3 && size == 1 && value == 4
		case 338:
			return data
		}
		if tag > 338 && insert == end {
			insert = i
		}
	}
	if !rgb || !four || !bits {
		return data
	}
	normalized := make([]byte, len(data)+12)
	copy(normalized, data[:insert])
	copy(normalized[insert+12:], data[insert:])
	le.PutUint16(normalized[start:], uint16(count+1))
	// ExtraSamples=2 指明非预乘 alpha，不能把原始 RGB 再乘一次透明度。
	le.PutUint16(normalized[insert:], 338)
	le.PutUint16(normalized[insert+2:], 3)
	le.PutUint32(normalized[insert+4:], 1)
	le.PutUint32(normalized[insert+8:], 2)
	return normalized
}
