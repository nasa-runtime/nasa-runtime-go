package nafka

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

var (
	ErrTransactionContextClosed = errors.New("Kafka transaction context is closed")
	ErrTransactionMissingAck    = errors.New("Kafka transaction batch is missing input acknowledgements")
	ErrTransactionHandler       = errors.New("Kafka transaction handler failed")
)

// TransactionInput 保留稳定事务输入的分区、位点和完整 Kafka 原文。
type TransactionInput struct {
	ConsumerPartition
	CommittedRecord
}

// TransactionOutput 提供事务合同内的明确输出坐标及原始 Kafka 数据。
type TransactionOutput struct {
	Destination ConsumerPartition
	Key         []byte
	Value       []byte
	Headers     []Header
	Timestamp   time.Time
}

// TransactionProcessor 同步处理一批输入。回调中的外部系统操作由各系统承担一致性。
type TransactionProcessor func(context.Context, *TransactionContext) error

type transactionStagedOutput struct {
	record     TransactionOutput
	deadLetter bool
}

// TransactionContext 在同一回调内暂存整批确认和输出，所有权由当前分配随时撤销。
type TransactionContext struct {
	mu         sync.Mutex
	ctx        context.Context
	plan       TransactionPlan
	input      []TransactionInput
	output     []transactionStagedOutput
	acked      []bool
	assignment uint64
	attempt    uint32
	bytes      uint64
	closed     bool
	rejected   error
}

// Records 业务作用：提供本批必须共同处理的有界 Kafka 输入。
// 参数说明: 无。
// 返回：未封存时返回当前输入的独立副本。修改副本不会改变事务位点、确认或原文。
func (c *TransactionContext) Records() []TransactionInput {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	result := make([]TransactionInput, len(c.input))
	for i, record := range c.input {
		result[i] = record
		result[i].CommittedRecord = cloneCommittedRecord(record.CommittedRecord)
	}
	return result
}

// Assignment 业务作用：辨别本地事务组中交付本批的代次。
// 参数说明: 无。
// 返回：当前句柄范围内的代次，空上下文返回 0。
func (c *TransactionContext) Assignment() uint64 {
	if c == nil {
		return 0
	}
	return c.assignment
}

// Attempt 业务作用：辨别当前输入批次的初次处理与确认中止后的重试。
// 参数说明: 无。
// 返回：本次运行从 1 开始的批次尝试次数，空上下文返回 0。
func (c *TransactionContext) Attempt() uint32 {
	if c == nil {
		return 0
	}
	return c.attempt
}

// Acknowledge 业务作用：暂存本批次一条输入的确认，使整批在手动模式下有资格提交。
// 参数说明：
// - index：Records() 返回的当前批次下标。
// 返回：合法下标重复确认保持原状态。越界会使整批不能提交。
func (c *TransactionContext) Acknowledge(index int) error {
	if c == nil {
		return ErrTransactionContextClosed
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.check(); err != nil {
		return err
	}
	if index < 0 || index >= len(c.input) {
		// 不属于当前批次的确认使整个输入前缀失去提交资格。
		c.rejected = ErrTransactionConfig
		return c.rejected
	}
	c.acked[index] = true
	return nil
}

// Send 业务作用：在事务内暂存计划批准的输出，不提前交付发送结果。
// 参数说明：
// - output：当前批准分区、原始正文、头和可选时间。
// 返回：本地成功接管返回 nil。坐标或字节超限时即使回调继续也必须拒绝整批。
func (c *TransactionContext) Send(output TransactionOutput) error {
	if c == nil {
		return ErrTransactionContextClosed
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.check(); err != nil {
		return err
	}
	return c.stage(output, false)
}

// DeadLetter 业务作用：在同一 Kafka 事务暂存失败输入原文，并暂存对应确认。
// 参数说明：
// - index：Records() 返回的本批输入下标。
// - destination：事务计划允许的实际死信分区。
// - reason：最多 1024 个 UTF-8 字节的脱敏原因。
// 返回：原文、可信来源头和确认共同暂存，Kafka 提交前对 read_committed 不可见。
func (c *TransactionContext) DeadLetter(index int, destination ConsumerPartition, reason string) error {
	if c == nil {
		return ErrTransactionContextClosed
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.check(); err != nil {
		return err
	}
	if index < 0 || index >= len(c.input) || len(reason) > 1024 || !utf8.ValidString(reason) {
		// 不能把批外坐标或无法表示的原因包装成可信死信证据。
		c.rejected = ErrTransactionConfig
		return c.rejected
	}
	input := c.input[index]
	headers, _, err := prepareDeadLetter(&input.CommittedRecord, input.ConsumerPartition, c.plan.SourceID,
		c.plan.ClusterID, c.plan.Group, reason, c.attempt, int(c.plan.Limits.MaxOutputBytes))
	if err != nil {
		c.rejected = err
		return err
	}
	timestamp := input.Timestamp
	if timestamp.Before(time.Unix(0, 0)) {
		timestamp = time.Time{}
	}
	err = c.stage(TransactionOutput{
		Destination: destination,
		Key:         input.Key,
		Value:       input.Value,
		Headers:     headers,
		Timestamp:   timestamp,
	}, true)
	if err != nil {
		return err
	}
	// 只有完整原文与可信来源均成功暂存后才确认，避免源位点没有对应死信。
	c.acked[index] = true
	return nil
}

// stage 业务作用：在持锁的活动上下文保存受批准、明确计费的输出。
// 参数说明：
// - output：业务或可信原文生成的输出。
// - deadLetter：由本次真实死信动作提供的分类。
// 返回：完整输出进入本批；非法坐标或超额时锁存失败。
func (c *TransactionContext) stage(output TransactionOutput, deadLetter bool) error {
	if !slices.Contains(c.plan.Outputs, output.Destination) ||
		!output.Timestamp.IsZero() && output.Timestamp.Before(time.Unix(0, 0)) {
		c.rejected = ErrTransactionConfig
		return c.rejected
	}
	var headerBytes uint64
	for _, header := range output.Headers {
		if header.Name == "" || !utf8.ValidString(header.Name) || strings.ContainsRune(header.Name, 0) {
			c.rejected = ErrTransactionConfig
			return c.rejected
		}
		headerBytes += uint64(len(header.Name)) + uint64(len(header.Value))
	}
	size := uint64(64) + uint64(len(output.Key)) + uint64(len(output.Value)) + headerBytes
	if len(output.Headers) > 256 || headerBytes > 64<<10 ||
		uint32(len(c.output)) >= c.plan.Limits.MaxOutputRecords || size > c.plan.Limits.MaxOutputBytes-c.bytes {
		// 先核对整批剩余预算，防止复制超额内容或提交已经被拒绝的局部输出。
		c.rejected = ErrCapacity
		return c.rejected
	}
	owned := cloneCommittedRecord(CommittedRecord{
		Key:     output.Key,
		Value:   output.Value,
		Headers: output.Headers,
	})
	output.Key, output.Value, output.Headers = owned.Key, owned.Value, owned.Headers
	c.output = append(c.output, transactionStagedOutput{
		record:     output,
		deadLetter: deadLetter,
	})
	c.bytes += size
	return nil
}

// check 业务作用：确认上下文仍可在锁内接受暂存动作。
// 参数说明: 无。
// 返回：失权、超过回调预算、拒绝或封存后不再修改批次。
func (c *TransactionContext) check() error {
	if c.closed || c.ctx == nil {
		return ErrTransactionContextClosed
	}
	if err := c.ctx.Err(); err != nil {
		return err
	}
	return c.rejected
}

// finish 业务作用：在回调退出后关停暂存权限并决定整批能否进入 Kafka 事务。
// 参数说明：
// - handlerErr：业务回调的终态结果。
// 返回：完整输出或独立批次失败。回调失败和手动确认不完整均不发布输出。
func (c *TransactionContext) finish(handlerErr error) ([]transactionStagedOutput, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	err := c.check()
	c.closed = true
	c.input = nil
	output := c.output
	c.output = nil
	if err != nil {
		return nil, err
	}
	if handlerErr != nil {
		return nil, ErrTransactionHandler
	}
	if c.plan.AckMode == ConsumerAckManual && slices.Contains(c.acked, false) {
		return nil, ErrTransactionMissingAck
	}
	return output, nil
}
