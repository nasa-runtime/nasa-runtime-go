package nafka

import (
	"context"
	"errors"
	"slices"
)

type transactionInputBatch struct {
	records []TransactionInput
	ends    []FixedPartitionPosition
	cursors []FixedPartitionPosition
	turn    int
}

// readBatch 业务作用：从当前分配轮流读取已提交原文，全部分区共用一份输入容量。
// 参数说明：
// - lease：当前真实组分配与稳定生产者。
// - cursors：各物理输入当前可读取的确切位置。
// - turn：本轮优先读取的分区下标。
// 返回：完整输入、参与分区的确切前缀和只读继续位置。旧代次或记录超限时不能发布局部结果。
func (t *assignedTransaction) readBatch(lease *transactionAssignmentLease, cursors []FixedPartitionPosition,
	turn int) (transactionInputBatch, error) {
	ctx, cancel := context.WithTimeout(lease.ctx, t.operation)
	defer cancel()
	limits := t.evidence.Plan.Limits
	batch := transactionInputBatch{
		cursors: slices.Clone(cursors),
		turn:    turn,
	}
	bytesLeft := int(limits.MaxBatchBytes)
	for n := range cursors {
		index := (turn + n) % len(cursors)
		position := cursors[index]
		page, err := readCommittedPage(ctx, lease.producer, CommittedRead{
			ClusterID:      position.ClusterID,
			Topic:          position.Topic,
			TopicID:        position.TopicID,
			PartitionCount: position.PartitionCount,
			Partition:      position.Partition,
			StartOffset:    &position.Offset,
			MaxRecords:     int(limits.MaxBatchRecords) - len(batch.records),
			MaxBytes:       bytesLeft,
			Timeout:        t.operation,
		})
		if errors.Is(err, ErrCapacity) && len(batch.records) != 0 {
			// 本轮剩余空间可能不足以容纳另一个分区的首条记录。先处理已取得的输入，下一轮先读该分区。
			batch.turn = index
			break
		}
		if err != nil {
			return transactionInputBatch{}, err
		}
		batch.cursors[index].Offset = page.NextOffset
		batch.turn = (index + 1) % len(cursors)
		if len(page.Records) == 0 {
			continue
		}
		for _, raw := range page.Records {
			used, err := transactionInputBytes(raw)
			if err != nil || used > bytesLeft {
				return transactionInputBatch{}, ErrCapacity
			}
			bytesLeft -= used
			batch.records = append(batch.records, TransactionInput{
				ConsumerPartition: position.ConsumerPartition,
				CommittedRecord:   raw,
			})
		}
		position.Offset = page.Records[len(page.Records)-1].Offset + 1
		batch.ends = append(batch.ends, position)
		if bytesLeft == 0 || len(batch.records) == int(limits.MaxBatchRecords) {
			break
		}
	}
	slices.SortFunc(batch.ends, func(first, second FixedPartitionPosition) int {
		return compareTransactionPartition(first.ConsumerPartition, second.ConsumerPartition)
	})
	return batch, nil
}

// transactionInputBytes 业务作用：按同一事务预算对已经取得的原文和重复头逐条计费。
// 参数说明：
// - record：已从真实分区取得的完整 Kafka 原文。
// 返回：包含固定消息开销的输入字节。头数量或头字节超限时拒绝整个批次。
func transactionInputBytes(record CommittedRecord) (int, error) {
	if len(record.Headers) > 256 {
		return 0, ErrCapacity
	}
	var headers int
	for _, header := range record.Headers {
		headers += len(header.Name) + len(header.Value)
	}
	if headers > 64<<10 {
		return 0, ErrCapacity
	}
	return 64 + len(record.Key) + len(record.Value) + headers, nil
}
