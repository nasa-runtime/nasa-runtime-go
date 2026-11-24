package nafka

import (
	"context"
	"errors"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"
)

var (
	ErrTransactionFenced        = errors.New("Kafka transaction producer was fenced")
	ErrTransactionCommitUnknown = errors.New("Kafka transaction commit outcome is unknown")
	ErrTransactionAbortUnknown  = errors.New("Kafka transaction abort outcome is unknown")
	ErrTransactionNative        = errors.New("Kafka rejected the transaction operation")
)

type transactionProducerIdentity struct {
	id    int64
	epoch int16
}

// transactionAPIVersions 业务作用：让显式加入组位点和 franz-go 的生产请求使用同一种 Kafka 事务协议。
// 参数说明: 无。
// 返回：保留常规版本协商，只限制必须成组使用的提交请求。无输出事务和有输出事务均通过协调器显式登记组。
func transactionAPIVersions() *kversion.Versions {
	versions := kversion.Stable()
	versions.SetMaxKeyVersion(int16(kmsg.TxnOffsetCommit), 4)
	versions.SetMaxKeyVersion(int16(kmsg.EndTxn), 4)
	return versions
}

// addTransactionGroup 业务作用：将输入组的内部位点分区纳入稳定生产者当前的 Kafka 事务。
// 参数说明：
// - ctx：请求的共同期限。
// - client：当前分配独占的事务生产者。
// - transactionalID：当前固定业务事务身份。
// - producer：初始化确认的实际 producer ID 和 epoch。
// - group：当前事务持有的实际组。
// 返回：协调器确认组已经纳入事务后成功。
func addTransactionGroup(ctx context.Context, client *kgo.Client, transactionalID string, producer transactionProducerIdentity, group string) error {
	request := kmsg.NewPtrAddOffsetsToTxnRequest()
	request.TransactionalID = transactionalID
	request.ProducerID = producer.id
	request.ProducerEpoch = producer.epoch
	request.Group = group
	response, err := request.RequestWith(ctx, client)
	if err != nil {
		return nativeTransactionError(err)
	}
	return nativeTransactionError(kerr.ErrorForCode(response.ErrorCode))
}

// stageTransactionOffsets 业务作用：向协调器暂存本批各输入分区的确切前缀，由 Kafka 验证成员及组代次。
// 参数说明：
// - ctx：本次提交准备的期限。
// - client：属于当前物理来源的事务生产者。
// - transactionalID：当前稳定的事务身份。
// - producer：实际初始化的 producer ID 和 epoch。
// - group：已验证的当前组。
// - member：实际组成员标识。
// - generation：该组分配的原生代次。
// - positions：各个输入最后一条成功处理记录的下一位置，按主题与分区排序。
// 返回：所有精确坐标已暂存后成功。未携带组代次的 broker 协议或不完整确认均拒绝整批。
func stageTransactionOffsets(ctx context.Context, client *kgo.Client, transactionalID string, producer transactionProducerIdentity,
	group, member string, generation int32, positions []FixedPartitionPosition) error {
	request := kmsg.NewPtrTxnOffsetCommitRequest()
	request.TransactionalID = transactionalID
	request.Group = group
	request.ProducerID = producer.id
	request.ProducerEpoch = producer.epoch
	request.MemberID = member
	request.Generation = generation
	expected := make(map[ConsumerPartition]struct{}, len(positions))
	for _, position := range positions {
		expected[position.ConsumerPartition] = struct{}{}
		if len(request.Topics) == 0 || request.Topics[len(request.Topics)-1].Topic != position.Topic {
			request.Topics = append(request.Topics, kmsg.TxnOffsetCommitRequestTopic{
				Topic:   position.Topic,
				TopicID: position.TopicID,
			})
		}
		entry := &request.Topics[len(request.Topics)-1]
		entry.Partitions = append(entry.Partitions, kmsg.TxnOffsetCommitRequestTopicPartition{
			Partition:   position.Partition,
			Offset:      position.Offset,
			LeaderEpoch: position.LeaderEpoch,
		})
	}
	response, err := request.RequestWith(ctx, client)
	if err != nil {
		return nativeTransactionError(err)
	}
	if response.Version < 3 || len(response.Topics) != len(request.Topics) {
		// 旧协议不能验证组代次。协调器响应不完整也不能作为实际暂存证据。
		return ErrTransactionNative
	}
	for _, topic := range response.Topics {
		for _, partition := range topic.Partitions {
			coordinate := ConsumerPartition{
				Topic:     topic.Topic,
				Partition: partition.Partition,
			}
			if _, ok := expected[coordinate]; !ok {
				return ErrTransactionNative
			}
			if err := nativeTransactionError(kerr.ErrorForCode(partition.ErrorCode)); err != nil {
				return err
			}
			delete(expected, coordinate)
		}
	}
	if len(expected) != 0 {
		return ErrTransactionNative
	}
	return nil
}

// endOffsetTransaction 业务作用：裁决只登记组位点且没有普通 Produce 调用的 Kafka 事务。
// 参数说明：
// - ctx：等待事务协调器裁决的期限。
// - client：该分配独占的事务生产者。
// - transactionalID：当前稳定事务身份。
// - producer：Kafka 已确认的 producer ID 和 epoch。
// - commit：是否提交事务，false 时要求确认中止。
// 返回：协调器明确接受裁决后才返回成功。
func endOffsetTransaction(ctx context.Context, client *kgo.Client, transactionalID string, producer transactionProducerIdentity, commit bool) error {
	request := kmsg.NewPtrEndTxnRequest()
	request.TransactionalID = transactionalID
	request.ProducerID = producer.id
	request.ProducerEpoch = producer.epoch
	request.Commit = commit
	response, err := request.RequestWith(ctx, client)
	if err != nil {
		return nativeTransactionError(err)
	}
	return nativeTransactionError(kerr.ErrorForCode(response.ErrorCode))
}

// confirmTransactionAbort 业务作用：当同一批中止回执不完整时向 Kafka 查询不可逆的裁决证据。
// 参数说明：
// - ctx：确认中止的剩余原生期限。
// - client：当前分配独占的 Kafka 客户端。
// - transactionalID：已经确认打开本批事务的稳定身份。
// - producer：本批原生 producer ID 和 epoch。
// 返回：同一身份明确处于 CompleteAbort 时成功。身份变化和不完整证据不能触发重放。
func confirmTransactionAbort(ctx context.Context, client *kgo.Client, transactionalID string, producer transactionProducerIdentity) error {
	request := kmsg.NewPtrDescribeTransactionsRequest()
	request.TransactionalIDs = []string{transactionalID}
	for {
		response, err := request.RequestWith(ctx, client)
		if err != nil || len(response.TransactionStates) != 1 {
			return ErrTransactionAbortUnknown
		}
		state := response.TransactionStates[0]
		if state.TransactionalID != transactionalID || state.ErrorCode != 0 {
			return ErrTransactionAbortUnknown
		}
		if state.ProducerID != producer.id || state.ProducerEpoch != producer.epoch {
			return ErrTransactionFenced
		}
		switch state.State {
		case "CompleteAbort":
			return nil
		case "PrepareAbort":
			// 中止标记尚在传播，只有同一 producer 的最终裁决才可授权下一批。
			waitKafkaDelay(ctx, 50*time.Millisecond)
			if ctx.Err() != nil {
				return ErrTransactionAbortUnknown
			}
		default:
			return ErrTransactionAbortUnknown
		}
	}
}

// nativeTransactionError 业务作用：把底层结果收敛到可据以停止、失权或继续的事务状态。
// 参数说明：
// - err：Kafka 协议或连接返回的结果。
// 返回：成功、明确 fencing、组失权或其它原生拒绝。网络错误不作为完成证据。
func nativeTransactionError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, ErrTransactionFenced), errors.Is(err, kerr.ProducerFenced), errors.Is(err, kerr.InvalidProducerEpoch):
		return ErrTransactionFenced
	case errors.Is(err, errTransactionRebalanced), errors.Is(err, kerr.IllegalGeneration), errors.Is(err, kerr.UnknownMemberID), errors.Is(err, kerr.RebalanceInProgress):
		return errTransactionRebalanced
	default:
		return ErrTransactionNative
	}
}
