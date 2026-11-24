package nafka

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

var errTransactionAborted = errors.New("Kafka transaction batch was aborted")

// runBatches 业务作用：让同一个组工作者按实际分配与稳定位置顺序处理批次。
// 参数说明: 无。
// 返回：无返回值。收到关闭后等待当前回调实际退出，遇到未裁决事务直接结束。
func (t *assignedTransaction) runBatches() {
	limits := t.evidence.Plan.Limits
	var active *transactionAssignmentLease
	var cursor int64
	var attempt uint32
	for t.ctx.Err() == nil {
		t.mu.Lock()
		lease, start := t.lease, t.snapshot.NextOffset
		t.mu.Unlock()
		if lease == nil {
			select {
			case <-t.changed:
			case <-t.ctx.Done():
			}
			continue
		}
		if active != lease {
			active, cursor, attempt = lease, start, 1
		}
		page, err := t.readBatch(lease, cursor, limits)
		switch {
		case lease.ctx.Err() != nil:
			continue
		case err != nil:
			t.stop(err)
			return
		case len(page.Records) == 0:
			cursor = page.NextOffset
			waitKafkaDelay(lease.ctx, 200*time.Millisecond)
			continue
		}
		next := page.Records[len(page.Records)-1].Offset + 1
		deadline := time.Now().Add(time.Duration(limits.TransactionTimeoutMillis) * time.Millisecond)
		output, err := t.prepareBatch(lease, page.Records, attempt)
		if err == nil {
			err = t.commitBatch(lease, page.TopicID, next, output, deadline)
		} else if lease.ctx.Err() == nil {
			// 回调退出前没有原生事务副作用，暂存失效后可以从原位置重新处理整批。
			err = errors.Join(errTransactionAborted, err)
		}
		switch {
		case err == nil:
			t.publishBatch(lease, next, len(page.Records), len(output))
			cursor, attempt = next, 1
		case errors.Is(err, ErrTransactionCommitUnknown), errors.Is(err, ErrTransactionAbortUnknown), errors.Is(err, ErrTransactionFenced):
			// 未知裁决和明确 fencing 不能继续发布或自动重放，必须保留失败事实。
			t.stop(err)
			return
		case lease.ctx.Err() != nil:
			continue
		case errors.Is(err, errTransactionRebalanced):
			// 等待原生组撤销并重新授予分配，失权期间不再次触发旧业务回调。
			<-lease.ctx.Done()
		case errors.Is(err, errTransactionAborted) && attempt <= limits.MaxAbortedRetries:
			attempt++
			waitKafkaDelay(lease.ctx, time.Duration(limits.RetryBackoffMillis)*time.Millisecond)
		default:
			t.stop(err)
			return
		}
	}
}

// waitKafkaDelay 业务作用：等待下一次受管 Kafka 请求的退避，失权或超时可立即终止等待。
// 参数说明：
// - ctx：当前分配的有效期。
// - delay：再次读取或调用业务前的等待间隔。
// 返回：无返回值。到期或分配取消时返回。
func waitKafkaDelay(ctx context.Context, delay time.Duration) {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

// readBatch 业务作用：从 fencing 后的确切输入位置读取有界的 read_committed 原文。
// 参数说明：
// - lease：当前原生分配及稳定生产者资格。
// - cursor：上次成功裁决或只读取证后的继续位置。
// - limits：本批最大输入数量和字节。
// 返回：完整物理页面或错误，不能用其他代次同名主题替换输入。
func (t *assignedTransaction) readBatch(lease *transactionAssignmentLease, cursor int64, limits TransactionLimits) (CommittedPage, error) {
	ctx, cancel := context.WithTimeout(lease.ctx, t.operation)
	defer cancel()
	var topicID [16]byte
	for _, topic := range t.evidence.Topics {
		if topic.Topic == lease.partition.Topic {
			topicID = topic.TopicID
			break
		}
	}
	return readCommittedPage(ctx, lease.producer, CommittedRead{
		ClusterID:      t.identity.cluster,
		Topic:          lease.partition.Topic,
		TopicID:        topicID,
		PartitionCount: 1,
		Partition:      lease.partition.Partition,
		StartOffset:    &cursor,
		MaxRecords:     int(limits.MaxBatchRecords),
		MaxBytes:       int(limits.MaxBatchBytes),
		Timeout:        t.operation,
	})
}

// prepareBatch 业务作用：向同步处理器交付当前代次的输入，并在实际退出后封存确认和输出。
// 参数说明：
// - lease：当前原生组分配，撤销会使所有暂存入口失效。
// - records：已按物理位置排序的完整输入。
// - attempt：当前批次在本地的处理次数。
// 返回：回调成功且确认约束完整时交付输出，否则整批拒绝。
func (t *assignedTransaction) prepareBatch(lease *transactionAssignmentLease, records []CommittedRecord, attempt uint32) ([]transactionStagedOutput, error) {
	ctx, cancel := context.WithTimeout(lease.ctx, time.Duration(t.evidence.Plan.Limits.HandlerTimeoutMillis)*time.Millisecond)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	input := make([]TransactionInput, len(records))
	for i, record := range records {
		input[i] = TransactionInput{
			ConsumerPartition: lease.partition,
			CommittedRecord:   record,
		}
	}
	batch := &TransactionContext{
		ctx:        ctx,
		plan:       t.evidence.Plan,
		input:      input,
		acked:      make([]bool, len(input)),
		assignment: lease.epoch,
		attempt:    attempt,
	}
	result := make(chan error, 1)
	go func() {
		err := ErrTransactionHandler
		defer func() {
			if recover() != nil {
				err = ErrTransactionHandler
			}
			result <- err
		}()
		if ctx.Err() == nil && !t.source.admission.Load() {
			err = t.processor(ctx, batch)
		}
	}()
	// 超时只撤销业务权威，等真实回调离开后才可交付另一批或退出事务组。
	return batch.finish(<-result)
}

// commitBatch 业务作用：把同一分配的输出和确切源位点放入一个 Kafka 事务。
// 参数说明：
// - lease：实际组成员代次与同一稳定 producer。
// - inputID：原生 Fetch 已确认的物理输入主题代次。
// - next：当前批实际处理前缀的下一位置。
// - output：已按预算冻结的全部输出。
// - deadline：该批从交付业务到协调器裁决的总期限。
// 返回：协调器确认提交后成功。确认中止、失权和未知裁决各保留独立结果。
func (t *assignedTransaction) commitBatch(lease *transactionAssignmentLease, inputID [16]byte, next int64,
	output []transactionStagedOutput, deadline time.Time) error {
	lease.mu.Lock()
	defer lease.mu.Unlock()
	ctx, cancel := context.WithDeadline(lease.ctx, minTime(deadline, time.Now().Add(t.operation)))
	defer cancel()
	position, err := t.checkBatchPosition(ctx, lease, inputID, next)
	if err != nil {
		return err
	}
	// 所有死信历史必须可保留，任一目标不合法时不能先发送批中的普通输出。
	if err := t.verifyDeadLetterTargets(ctx, lease.producer, output); err != nil {
		return errors.Join(errTransactionAborted, err)
	}
	// 只有当前真实组成员可以让事务进入协调器，回调失败没有机会发出业务写入。
	if err := t.checkMember(ctx, lease.producer, lease.member, lease.generation); err != nil {
		return err
	}
	withOutput := len(output) != 0
	if withOutput {
		if err := lease.producer.BeginTransaction(); err != nil {
			return nativeTransactionError(err)
		}
	}
	nativeSent := false
	err = addTransactionGroup(ctx, lease.producer, t.identity.id, lease.identity, t.evidence.Plan.Group)
	opened := err == nil
	if err == nil && withOutput {
		nativeSent, err = sendTransactionOutput(ctx, lease.producer, output)
	}
	if err == nil {
		// 实际生产回执仍属事务内部。必须拿到带源组代次的物理位点暂存回执才能提交。
		err = stageTransactionOffset(ctx, lease.producer, t.identity.id, lease.identity,
			t.evidence.Plan.Group, lease.member, lease.generation, position)
	}
	if err == nil {
		_, err = t.checkBatchPosition(ctx, lease, inputID, next)
	}
	if err == nil {
		// 保留配置与写入可以并发变化，裁决前再确认目标仍属于冻结代次且保持历史。
		err = t.verifyDeadLetterTargets(ctx, lease.producer, output)
	}
	if err == nil {
		err = t.checkMember(ctx, lease.producer, lease.member, lease.generation)
	}
	if err == nil {
		t.mu.Lock()
		if t.lease != lease || t.snapshot.Closing || t.source.admission.Load() || lease.ctx.Err() != nil {
			err = errTransactionRebalanced
		}
		t.mu.Unlock()
	}
	if err != nil {
		return t.abortBatch(lease, withOutput, opened, nativeSent, err)
	}
	// 准备已通过真实协调器的成员检查。提交发出后须等待原生裁决，关闭仅停止新的准入。
	end, stop := context.WithDeadline(context.Background(), minTime(deadline, time.Now().Add(t.operation)))
	defer stop()
	if withOutput {
		err = nativeTransactionError(lease.producer.EndTransaction(end, kgo.TryCommit))
	} else {
		err = endOffsetTransaction(end, lease.producer, t.identity.id, lease.identity, true)
	}
	if err != nil && !errors.Is(err, ErrTransactionFenced) {
		return ErrTransactionCommitUnknown
	}
	return err
}

// verifyDeadLetterTargets 业务作用：确认通过 DeadLetter 动作登记的实际目标允许完整保留历史。
// 参数说明：
// - ctx：当前准备或裁决前的原生操作期限。
// - client：当前分配的实际 Kafka 客户端。
// - output：已封存的全部事务输出及其真实死信分类。
// 返回：所有真实死信目标的集群、主题代次和保留策略有效后成功。
func (t *assignedTransaction) verifyDeadLetterTargets(ctx context.Context, client *kgo.Client, output []transactionStagedOutput) error {
	var inspected map[string]struct{}
	for _, item := range output {
		topic := item.record.Destination.Topic
		if _, done := inspected[topic]; done || !item.deadLetter {
			continue
		}
		target, err := inspectDeadLetterTarget(ctx, client, topic)
		if err != nil {
			return err
		}
		if target.ClusterID != t.identity.cluster {
			return ErrTransactionIsolation
		}
		if !slices.ContainsFunc(t.evidence.Topics, func(evidence TransactionTopicEvidence) bool {
			return evidence.Topic == topic && evidence.TopicID == target.TopicID
		}) {
			return ErrTransactionTopology
		}
		if inspected == nil {
			inspected = make(map[string]struct{})
		}
		inspected[topic] = struct{}{}
	}
	return nil
}

// minTime 业务作用：将原生操作截止时间限制在整批期限内。
// 参数说明：
// - first：批次总期限。
// - second：单次原生操作期限。
// 返回：较早截止时刻。
func minTime(first, second time.Time) time.Time {
	if first.Before(second) {
		return first
	}
	return second
}

// checkBatchPosition 业务作用：用实际 Metadata 验证批次输入及全部输出仍属于原事务计划。
// 参数说明：
// - ctx：准备当前位点的原生操作期限。
// - lease：提供原生生产者和唯一输入分区。
// - inputID：原生 Fetch 验证的输入主题 ID。
// - next：确切的已处理前缀。
// 返回：可交给协调器的物理位点，集群、主题、分区或保留位置变化时拒绝。
func (t *assignedTransaction) checkBatchPosition(ctx context.Context, lease *transactionAssignmentLease, inputID [16]byte,
	next int64) (FixedPartitionPosition, error) {
	plan := t.evidence.Plan
	topics, err := inspectTransactionTopics(ctx, lease.producer, plan, transactionPlanTopics(plan), true)
	if err != nil {
		return FixedPartitionPosition{}, err
	}
	if !slices.Equal(topics, t.evidence.Topics) {
		return FixedPartitionPosition{}, ErrTransactionTopology
	}
	input, err := inspectPartition(ctx, lease.producer, lease.partition.Topic, lease.partition.Partition)
	if err != nil {
		return FixedPartitionPosition{}, err
	}
	if input.bounds.ClusterID != plan.ClusterID || input.bounds.TopicID != inputID || input.bounds.PartitionCount != 1 {
		return FixedPartitionPosition{}, ErrTransactionTopology
	}
	if next < input.bounds.BeginningOffset || next > input.bounds.StableEndOffset {
		return FixedPartitionPosition{}, ErrFixedOffset
	}
	return FixedPartitionPosition{
		ConsumerPartition: lease.partition,
		ClusterID:         plan.ClusterID,
		TopicID:           inputID,
		LeaderEpoch:       input.leader.epoch,
		Offset:            next,
	}, nil
}

// sendTransactionOutput 业务作用：在已经登记的 Kafka 事务内按批准分区发送冻结原文。
// 参数说明：
// - ctx：此次批量生产的原生期限。
// - producer：当前分配独占的物理事务生产者。
// - outputs：回调封存的批准输出。
// 返回：至少一条实际原生回执时第一项为真。此时输出仍需事务裁决才能生效。
func sendTransactionOutput(ctx context.Context, producer *kgo.Client, outputs []transactionStagedOutput) (bool, error) {
	records := make([]*kgo.Record, len(outputs))
	for i, staged := range outputs {
		output := staged.record
		headers := make([]kgo.RecordHeader, len(output.Headers))
		for j, header := range output.Headers {
			headers[j] = kgo.RecordHeader{
				Key:   header.Name,
				Value: header.Value,
			}
		}
		records[i] = &kgo.Record{
			Topic:     output.Destination.Topic,
			Partition: output.Destination.Partition,
			Timestamp: output.Timestamp,
			Key:       output.Key,
			Value:     output.Value,
			Headers:   headers,
		}
	}
	success := false
	results := producer.ProduceSync(ctx, records...)
	for _, result := range results {
		if result.Err == nil {
			success = true
		}
	}
	return success, nativeTransactionError(results.FirstErr())
}

// abortBatch 业务作用：对未取得提交资格的原生事务请求中止，并保持源位点不动。
// 参数说明：
// - lease：持有该事务生产者的分配，即使已失权也必须尝试裁决本批。
// - withOutput：是否打开 franz-go 的生产事务。
// - opened：组协调位点已由 Kafka 确认登记到本批。
// - nativeSent：是否已收到实际成功的 Produce 回执。
// - reason：不能提交的原因。
// 返回：明确中止、明确 fencing 或未知中止。未知状态不允许重试业务。
func (t *assignedTransaction) abortBatch(lease *transactionAssignmentLease, withOutput, opened, nativeSent bool, reason error) error {
	if errors.Is(reason, ErrTransactionFenced) {
		return reason
	}
	ctx, cancel := context.WithTimeout(context.Background(), t.operation)
	defer cancel()
	var err error
	if withOutput {
		// 原生缓冲必须先退出，避免旧批次迟到的生产请求跨越中止。
		err = lease.producer.AbortBufferedRecords(ctx)
		if err == nil {
			err = lease.producer.EndTransaction(ctx, kgo.TryAbort)
		}
	}
	if err == nil && !nativeSent {
		// franz-go 未见成功 Produce 时可能没有发出 EndTxn，显式裁决已经登记的组位点。
		err = endOffsetTransaction(ctx, lease.producer, t.identity.id, lease.identity, false)
	}
	err = nativeTransactionError(err)
	if err != nil && !errors.Is(err, ErrTransactionFenced) && opened {
		// 只在 broker 已确认本批已打开时回查状态，避免把上一批中止错认成当前批结果。
		err = confirmTransactionAbort(ctx, lease.producer, t.identity.id, lease.identity)
	}
	if errors.Is(err, ErrTransactionFenced) {
		return err
	}
	if err != nil {
		return ErrTransactionAbortUnknown
	}
	return errors.Join(errTransactionAborted, reason)
}

// publishBatch 业务作用：只在 Kafka 确认原子提交后更新本地确认计数和分配游标。
// 参数说明：
// - lease：提交时使用的原分配资格。
// - next：Kafka 已确认的下次读取位置。
// - inputs：本批确认的输入数量。
// - outputs：同批原子发布的输出数量。
// 返回：无返回值。失权后保留已裁决计数，但不改新分配起点。
func (t *assignedTransaction) publishBatch(lease *transactionAssignmentLease, next int64, inputs, outputs int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	// 原生成功是最终事实，旧代次结果不能替新代次发布读取位置。
	t.snapshot.CommittedBatches++
	t.snapshot.CommittedInputs += uint64(inputs)
	t.snapshot.CommittedOutputs += uint64(outputs)
	if t.lease == lease && !t.snapshot.Closing && lease.ctx.Err() == nil {
		t.snapshot.NextOffset = next
	}
}
