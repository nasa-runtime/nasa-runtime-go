package nafka

import (
	"context"
	"errors"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// worker 业务作用：在任务独占责任内串行处理每个实际分区，不与其它 worker 重叠。
// 参数说明：
// - client：固定来源的只读 Kafka 客户端。
// - physical：该任务首次冻结的实际分区与 TopicID。
// 返回：无返回值。回调和持久确认退出后才释放 worker 额度。
func (t *replayTask) worker(client *kgo.Client, physical []ReplayPartition) {
	defer func() {
		t.mu.Lock()
		t.status.Workers--
		t.signalLocked()
		t.mu.Unlock()
	}()
	for t.ctx.Err() == nil {
		index := int(t.nextIndex.Add(1) - 1)
		if index >= len(physical) {
			return
		}
		if err := t.consume(client, physical, index); err != nil {
			if !errors.Is(err, context.Canceled) || t.ctx.Err() == nil && !t.source.admission.Load() {
				t.fail(err, nil)
			}
			return
		}
	}
}

// consume 业务作用：读取并逐条确认一个原冻结分区，空洞仍以实际 Fetch 证据推进。
// 参数说明：
// - client：实际只读 Kafka 客户端。
// - physical：本次已经核实的全部物理分区。
// - index：由本 worker 独占的分区下标。
// 返回：该分区完成、确认取消或明确业务及 broker 失败。
func (t *replayTask) consume(client *kgo.Client, physical []ReplayPartition, index int) error {
	position := physical[index]
	for t.awaitUnpaused() {
		current := t.published()
		rangeState := current.Positions[index]
		if rangeState.NextOffset == rangeState.EndOffset {
			return nil
		}
		ctx, cancel := context.WithTimeout(t.ctx, t.operation)
		page, err := readCommittedPage(ctx, client, CommittedRead{
			ClusterID:      position.ClusterID,
			Topic:          position.Topic,
			TopicID:        position.TopicID,
			PartitionCount: position.PartitionCount,
			Partition:      position.Partition,
			StartOffset:    &rangeState.NextOffset,
			EndOffset:      &rangeState.EndOffset,
			MaxRecords:     1,
			MaxBytes:       t.maxBytes,
			Timeout:        t.operation,
		})
		waitErr := ctx.Err()
		cancel()
		if err != nil {
			if waitErr != nil {
				return waitErr
			}
			if errors.Is(err, ErrReadIdentity) {
				return ErrReplayIdentityChanged
			}
			if errors.Is(err, ErrTopologyChanged) {
				return ErrReplayPartitionsChanged
			}
			return err
		}
		if len(page.Records) == 0 {
			if page.NextOffset <= rangeState.NextOffset {
				return ErrObservation
			}
			// 中止消息和控制记录也占真实 Kafka 位置，仅在整页实际扫描后确认空洞。
			if _, err := t.verifySource(client, t.published(), physical); err != nil {
				return err
			}
			if err := t.verifyLease(); err != nil {
				return err
			}
			if err := t.advance(index, page.NextOffset, false); err != nil {
				return err
			}
			continue
		}
		if err := t.handleRecord(client, physical, index, page.Records[0]); err != nil {
			return err
		}
	}
	return t.ctx.Err()
}

// handleRecord 业务作用：在共享速率和持久独占权下接纳一条实际回放记录。
// 参数说明：
// - client：确定同源的只读 Kafka 客户端。
// - physical：本任务已经固定的原生证据。
// - index：原冻结分区在完整向量中的下标。
// - raw：Kafka 已确认且属于冻结范围的原始记录。
// 返回：实际业务成功并持久推进后成功。身份、权威或回调失败时不能确认该记录。
func (t *replayTask) handleRecord(client *kgo.Client, physical []ReplayPartition, index int, raw CommittedRecord) error {
	position := physical[index]
	size := replayRecordBytes(position.Topic, raw)
	if size > uint64(t.maxBytes) {
		return ErrCapacity
	}
	t.mu.Lock()
	t.status.InFlightRecords++
	t.status.InFlightBytes += size
	t.mu.Unlock()
	admitted := false
	defer func() {
		t.mu.Lock()
		t.status.InFlightRecords--
		t.status.InFlightBytes -= size
		if admitted {
			t.active--
		}
		t.signalLocked()
		t.mu.Unlock()
	}()
	if !t.admit(size) {
		return context.Canceled
	}
	admitted = true
	// 限速和暂停等待可能跨越实际目录变化，业务前重新核对物理来源及处理合同。
	if _, err := t.verifySource(client, t.published(), physical); err != nil {
		return err
	}
	fingerprint, err := replayCall(ErrReplayProcessing, func() (string, error) {
		return t.processor.Fingerprint(), nil
	})
	if err != nil {
		return err
	}
	if fingerprint != t.plan.PipelineFingerprint {
		return ErrReplayContractMismatch
	}
	if err := t.verifyLease(); err != nil {
		return err
	}
	input := ReplayRecord{
		ClusterID: position.ClusterID,
		TopicID:   position.TopicID,
		ConsumerPartition: ConsumerPartition{
			Topic:     position.Topic,
			Partition: position.Partition,
		},
		CommittedRecord: raw,
	}
	_, err = replayCall(ErrReplayProcessing, func() (struct{}, error) {
		if t.ctx.Err() != nil || t.source.admission.Load() {
			return struct{}{}, context.Canceled
		}
		return struct{}{}, t.processor.Process(t.ctx, input)
	})
	if err != nil {
		if errors.Is(err, context.Canceled) && (t.ctx.Err() != nil || t.source.admission.Load()) {
			return context.Canceled
		}
		return ErrReplayProcessing
	}
	return t.advance(index, raw.Offset+1, true)
}

// replayRecordBytes 业务作用：按共同回放合同对原文和实际驻留的主题及头部元数据计费。
// 参数说明：
// - topic：此记录的真实来源主题。
// - raw：已读取的完整 Kafka 原文。
// 返回：包含记录和每个头部固定开销的字节数，与限速使用同一口径。
func replayRecordBytes(topic string, raw CommittedRecord) uint64 {
	size := uint64(128) + uint64(len(topic)) + uint64(len(raw.Key)) + uint64(len(raw.Value))
	for _, header := range raw.Headers {
		size += 16 + uint64(len(header.Name)) + uint64(len(header.Value))
	}
	return size
}

// awaitUnpaused 业务作用：暂停时停止发起新的 Kafka 读取，取消通知可终止等待。
// 参数说明: 无。
// 返回：当前仍可读取下一记录时为 true。
func (t *replayTask) awaitUnpaused() bool {
	for {
		t.mu.Lock()
		if t.stopping || t.source.admission.Load() {
			t.mu.Unlock()
			return false
		}
		paused, changed := t.paused, t.changed
		t.mu.Unlock()
		if !paused {
			return true
		}
		select {
		case <-t.ctx.Done():
			return false
		case <-changed:
		}
	}
}

// admit 业务作用：在同一门内核对暂停、关闭和本任务共享的条数及字节速率。
// 参数说明：
// - size：本记录实际占用的计费字节。
// 返回：记录取得本次处理权后为 true，暂停等待可随实际退出而结束。
func (t *replayTask) admit(size uint64) bool {
	for {
		t.mu.Lock()
		if t.stopping || t.source.admission.Load() {
			t.mu.Unlock()
			return false
		}
		now := time.Now()
		wait := max(t.nextRecord.Sub(now), t.nextBytes.Sub(now))
		if !t.paused && wait <= 0 {
			t.nextRecord = now.Add(replayDelay(1, t.plan.Limits.RecordsPerSecond))
			t.nextBytes = now.Add(replayDelay(size, t.plan.Limits.BytesPerSecond))
			t.active++
			t.mu.Unlock()
			return true
		}
		paused, changed := t.paused, t.changed
		t.mu.Unlock()
		if paused {
			select {
			case <-t.ctx.Done():
				return false
			case <-changed:
			}
			continue
		}
		timer := time.NewTimer(wait)
		select {
		case <-t.ctx.Done():
			timer.Stop()
			return false
		case <-changed:
		case <-timer.C:
		}
		timer.Stop()
	}
}

// replayDelay 业务作用：计算一个记录或它的字节应占用的共同再准入间隔。
// 参数说明：
// - units：当前一条原生记录或已限制的字节数。
// - perSecond：声明的每秒额度，零表示不限此维度。
// 返回：向上取整的等待间隔，确保高额度也能保留明确的时间边界。
func replayDelay(units, perSecond uint64) time.Duration {
	if perSecond == 0 {
		return 0
	}
	return time.Duration((units*uint64(time.Second) + perSecond - 1) / perSecond)
}
