package namapper_core

import (
	"errors"
	"iter"
)

var ErrBatchSize = errors.New("namapper: batch size must be positive")

// BatchChunks 业务作用：按最大元素数同步借用原切片的批次，不复制业务对象或改变事务边界。
// 参数说明：
// - items：宿主持有的原切片；遍历和使用批次期间宿主负责元素并发访问。
// - chunkSize：必须为正的每批最大元素数。
// 返回：可重复遍历的同步序列，空切片不产生批次；提前停止立即结束，不启动后台工作，非法大小返回ErrBatchSize。
func BatchChunks[T any](items []T, chunkSize int) (iter.Seq[[]T], error) {
	if chunkSize <= 0 {
		return nil, ErrBatchSize
	}
	return func(yield func([]T) bool) {
		for offset := 0; offset < len(items); {
			// 只对剩余长度做加法，避免大批次整数环绕；限制cap防止append覆盖下一批的原元素。
			end := offset + min(chunkSize, len(items)-offset)
			if !yield(items[offset:end:end]) {
				return
			}
			offset = end
		}
	}, nil
}
