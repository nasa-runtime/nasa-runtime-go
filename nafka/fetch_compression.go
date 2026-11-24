package nafka

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"errors"
	"io"

	"github.com/klauspost/compress/s2"
	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
	"github.com/twmb/franz-go/pkg/kgo"
)

type pageDecompressor struct {
	snappy kgo.Decompressor
}

// Decompress 业务作用：在解析 Fetch 批次前约束实际解压输出，压缩数据不能越过读页的内存边界。
// 参数说明：
// - data：Kafka 批次中的压缩记录区。
// - codec：已由 Kafka 批次声明的压缩种类。
// 返回：容量内的独立解压数据，无法解压或超限时拒绝整批。
func (d pageDecompressor) Decompress(data []byte, codec kgo.CompressionCodecType) ([]byte, error) {
	switch codec {
	case kgo.CodecGzip:
		reader, err := gzip.NewReader(bytes.NewReader(data))
		if err != nil {
			return nil, ErrObservation
		}
		defer reader.Close()
		return readCompressedPage(reader)
	case kgo.CodecLz4:
		return readCompressedPage(lz4.NewReader(bytes.NewReader(data)))
	case kgo.CodecZstd:
		reader, err := zstd.NewReader(
			bytes.NewReader(data),
			zstd.WithDecoderConcurrency(1),
			zstd.WithDecoderMaxMemory(maxCommittedPageBytes),
		)
		if err != nil {
			return nil, ErrObservation
		}
		defer reader.Close()
		return readCompressedPage(reader)
	case kgo.CodecSnappy:
		if err := checkSnappyPage(data); err != nil {
			return nil, err
		}
		return d.snappy.Decompress(data, codec)
	default:
		return nil, ErrObservation
	}
}

// readCompressedPage 业务作用：限制流式解压读取，避免压缩批次以连续扩容隐藏实际资源用量。
// 参数说明：
// - reader：有界地读取单个 Kafka 批次的解压流。
// 返回：完整的小于或等于上限的记录区；解压失败或超出时返回错误。
func readCompressedPage(reader io.Reader) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(reader, maxCommittedPageBytes+1))
	if len(data) > maxCommittedPageBytes || errors.Is(err, zstd.ErrDecoderSizeExceeded) {
		return nil, ErrCapacity
	}
	if err != nil {
		return nil, ErrObservation
	}
	return data, nil
}

// checkSnappyPage 业务作用：在 Snappy 预分配输出前验证原始块或 Kafka Xerial 分块的总声明大小。
// 参数说明：
// - data：完整 Snappy 批次字节。
// 返回：各分块声明的总解压大小可容纳时成功，损坏或过量的声明返回错误。
func checkSnappyPage(data []byte) error {
	if !bytes.HasPrefix(data, []byte("\x82SNAPPY\x00")) {
		size, err := s2.DecodedLen(data)
		if err != nil {
			return ErrObservation
		}
		if size > maxCommittedPageBytes {
			return ErrCapacity
		}
		return nil
	}
	if len(data) < 16 {
		return ErrObservation
	}
	data = data[16:]
	remaining := maxCommittedPageBytes
	for len(data) != 0 {
		if len(data) < 4 {
			return ErrObservation
		}
		size := uint64(binary.BigEndian.Uint32(data[:4]))
		if size == 0 || size > uint64(len(data)-4) {
			return ErrObservation
		}
		end := 4 + int(size)
		decoded, err := s2.DecodedLen(data[4:end])
		if err != nil {
			return ErrObservation
		}
		if decoded > remaining {
			return ErrCapacity
		}
		remaining -= decoded
		data = data[end:]
	}
	return nil
}
