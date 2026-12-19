package nadis

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/binary"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/redis/go-redis/v9"
)

// 两份内核沿用原生账本的 KEYS、ARGV、回执及 TTL 语义。
//
//go:embed lua/idempotent_counter_bucket.lua
var nonceBucketScript string

//go:embed lua/idempotent_counter_hfe.lua
var nonceFieldScript string

// NonceCounterCode 是原子计数脚本的封闭回执状态。
type NonceCounterCode string

const (
	NonceApplied            NonceCounterCode = "APPLIED"
	NonceAppliedTTLMissing  NonceCounterCode = "APPLIED_TTL_MISSING"
	NonceDuplicate          NonceCounterCode = "DUPLICATE"
	NonceRejectedLedgerType NonceCounterCode = "REJECTED_LEDGER_TYPE"
	NonceRejectedOperation  NonceCounterCode = "REJECTED_OPERATION"
	NonceRejectedCommand    NonceCounterCode = "REJECTED_COMMAND"
)

// NonceCounterReceipt 保存首次精确计数值和本次获得的应用、重放或拒绝状态。
type NonceCounterReceipt[T int64 | float64] struct {
	Code  NonceCounterCode
	Value T
}

// NonceCounterRejection 表示 Redis 明确拒绝，原子脚本未修改目标计数。
type NonceCounterRejection struct {
	Code NonceCounterCode
}

// Error 业务作用：公开共享脚本的确定性拒绝类别。
// 参数说明：无。
// 返回：稳定且不含目标键、nonce 和服务端原始参数的诊断。
func (e *NonceCounterRejection) Error() string {
	return "nadis nonce counter: " + string(e.Code)
}

type nonceCounterOperation struct {
	family byte
	verb   string
}

var (
	nonceStringIncr = nonceCounterOperation{family: 1, verb: "STR_INCR"}
	nonceStringDecr = nonceCounterOperation{family: 1, verb: "STR_DECR"}
	nonceHashIncr   = nonceCounterOperation{family: 2, verb: "HASH_INCR"}
	nonceHashDecr   = nonceCounterOperation{family: 2, verb: "HASH_DECR"}
	nonceZSetIncr   = nonceCounterOperation{family: 3, verb: "ZSET_INCR"}
)

// nonceSlotTokens 按原生候选序枚举，共享 Redis 槽位采用稳定的首个 token。
var nonceSlotTokens = sync.OnceValue(func() *[16384]string {
	var tokens [16384]string
	left := len(tokens)
	// 每个槽使用按 base36 递增首次命中的原生 token，现有账本依赖这个精确顺序。
	for index := uint64(0); left > 0; index++ {
		token := "s" + strconv.FormatUint(index, 36)
		slot := RedisSlot([]byte(token))
		if tokens[slot] == "" {
			tokens[slot] = token
			left--
		}
	}
	return &tokens
})

// nonceFramedDigest 业务作用：用共享长度前缀编码区分相邻的原始二进制身份段。
// 参数说明：
//   - parts：按协议给定顺序传入的计数结构、字段或成员及 nonce 原字节。
//
// 返回：可用于账本分片或记录字段的 32 字节 SHA-256 摘要。
func nonceFramedDigest(parts ...[]byte) [32]byte {
	h := sha256.New()
	for _, part := range parts {
		var size [4]byte
		binary.BigEndian.PutUint32(size[:], uint32(len(part)))
		h.Write(size[:])
		h.Write(part)
	}
	var digest [32]byte
	h.Sum(digest[:0])
	return digest
}

type nonceCounterCall struct {
	script string
	keys   []string
	args   []any
}

// invocation 业务作用：生成直发与流水线共同使用的原生键、值及脚本参数。
// 参数说明：
//   - operation：计数结构与方向，只有结构参与判重。
//   - key：计数键的 Redis 原始字节。
//   - member：Hash 字段、ZSet 成员原字节，String 为空。
//   - delta：Redis 原生命令解读的十进制增量。
//   - nonce：稳定、非空的业务事件文本，使用原始 UTF-8 字节。
//
// 返回：已确认布局上的同槽命令；非法身份或未准备的入口拒绝发出命令。
func (c *NonceCounter) invocation(operation nonceCounterOperation, key, member, delta, nonce string) (nonceCounterCall, error) {
	if c == nil || (c.mode != NonceTTLField && c.mode != NonceTTLBucket) ||
		!utf8.ValidString(nonce) || strings.TrimSpace(nonce) == "" ||
		uint64(len(member)) > math.MaxUint32 || uint64(len(nonce)) > math.MaxUint32 {
		return nonceCounterCall{}, newErr(KindConfig, "nonce 计数账本或身份无效")
	}
	family := []byte{operation.family}
	target := []byte(key)
	slot := RedisSlot(target)
	tokens := nonceSlotTokens()
	digest := sha256.Sum256(target)
	material := nonceFramedDigest(family, []byte(member))
	shard := binary.BigEndian.Uint32(material[:4]) & (c.config.LedgerShards - 1)
	base := fmt.Sprintf("%s:{%s}:%x:%d", c.config.LedgerPrefix, tokens[slot], digest, shard)
	record := nonceFramedDigest(family, []byte(member), []byte(nonce))
	call := nonceCounterCall{
		script: nonceFieldScript,
		keys:   []string{key, base},
		args:   []any{string(record[:]), operation.verb, member, delta, c.config.NonceTTLMillis, c.config.BucketSpanMS},
	}
	if c.mode == NonceTTLBucket {
		call.script = nonceBucketScript
		call.keys = make([]string, 1, c.buckets+1)
		call.keys[0] = key
		for index := 0; index < c.buckets; index++ {
			call.keys = append(call.keys, base+":"+strconv.Itoa(index))
		}
	}
	return call, nil
}

// decodeNonceReceipt 业务作用：完整保留共享回执，区分精确结果、确定拒绝和可能已经执行。
// 参数说明：
//   - raw：Redis 原子脚本的三个回执字段。
//
// 返回：已知结局；数字或回执缺失时返回执行未知，业务可在原窗口内用同 nonce 重试。
func decodeNonceReceipt[T int64 | float64](raw any) (NonceCounterReceipt[T], error) {
	items, ok := raw.([]any)
	if !ok || len(items) != 3 {
		return NonceCounterReceipt[T]{}, newErr(KindExecutionUnknown, "nonce 计数回执形状无效")
	}
	code, codeOK := items[0].(string)
	value, valueOK := items[1].(string)
	_, detailOK := items[2].(string)
	if !codeOK || !valueOK || !detailOK {
		return NonceCounterReceipt[T]{}, newErr(KindExecutionUnknown, "nonce 计数回执字段无效")
	}
	receipt := NonceCounterReceipt[T]{Code: NonceCounterCode(code)}
	switch receipt.Code {
	case NonceRejectedLedgerType, NonceRejectedOperation, NonceRejectedCommand:
		if value == "" {
			return receipt, &NonceCounterRejection{Code: receipt.Code}
		}
	case NonceApplied, NonceAppliedTTLMissing, NonceDuplicate:
		switch any(receipt.Value).(type) {
		case int64:
			number, err := strconv.ParseInt(value, 10, 64)
			if err == nil && strconv.FormatInt(number, 10) == value {
				receipt.Value = T(number)
				return receipt, nil
			}
		case float64:
			number, err := strconv.ParseFloat(value, 64)
			if err == nil && !math.IsNaN(number) {
				receipt.Value = T(number)
				return receipt, nil
			}
		}
	}
	return NonceCounterReceipt[T]{}, newErr(KindExecutionUnknown, "nonce 计数回执状态或结果无法确认")
}

// applyNonceCounter 业务作用：直发一条共享原子计数命令，保留原 nonce 下的结算权威。
// 参数说明：
//   - ctx：本次结算的上下文和期限。
//   - counter：已确认的共享账本入口。
//   - operation：计数结构与方向。
//   - key：业务计数键。
//   - member：结构内的字段或成员，String 时为空。
//   - delta：提交给 Redis 解析的数值文本。
//   - nonce：重试时保持不变的业务事件标识。
//
// 返回：计数回执；发送前错误可直接处理，发出之后无完整回执时保留执行未知。
func applyNonceCounter[T int64 | float64](ctx context.Context, counter *NonceCounter, operation nonceCounterOperation, key, member, delta, nonce string) (NonceCounterReceipt[T], error) {
	if ctx == nil {
		return NonceCounterReceipt[T]{}, newErr(KindConfig, "nonce 计数缺少上下文")
	}
	if err := ctx.Err(); err != nil {
		return NonceCounterReceipt[T]{}, err
	}
	call, err := counter.invocation(operation, key, member, delta, nonce)
	if err != nil {
		return NonceCounterReceipt[T]{}, err
	}
	raw, err := EvalOnce(ctx, counter.client, call.script, call.keys, call.args...)
	if err != nil {
		// Lua 可能在任何写入之后返回错误，必须保留结果未知并让调用方保留原 nonce。
		return NonceCounterReceipt[T]{}, &NedisError{
			Kind:    KindExecutionUnknown,
			Msg:     "nonce 计数回执未知，请在保证窗口内使用原 nonce",
			Wrapped: err,
		}
	}
	return decodeNonceReceipt[T](raw)
}

// NonceCounterSession 使用显式有界 Pipeline，逐命令保留原子计数回执。会话由单调用方顺序使用。
type NonceCounterSession struct {
	counter *NonceCounter
	session *Session
}

// Pipeline 业务作用：在冻结布局内创建可顺序入队的计数会话。
// 参数说明：无。
// 返回：会话本身不发送命令，分段满载或 Execute 时才发出；未准备入口的请求以配置错误拒绝。
func (c *NonceCounter) Pipeline() *NonceCounterSession {
	session := &NonceCounterSession{counter: c}
	if c != nil && c.client != nil {
		session.session = NewPipeline(c.client)
	}
	return session
}

// Execute 业务作用：发出流水线最后一段计数请求，各条独立结算。
// 参数说明：
//   - ctx：发送剩余段所用期限。
//
// 返回：段级传输结局；确定性拒绝与精确计数值由对应 Ticket 读取。
func (s *NonceCounterSession) Execute(ctx context.Context) error {
	if s == nil || s.session == nil || ctx == nil {
		return newErr(KindConfig, "nonce 流水线缺少已确认的来源或上下文")
	}
	return s.session.Execute(ctx)
}

// NonceCounterTicket 保存一次计数的逐命令结局。
type NonceCounterTicket[T int64 | float64] struct {
	ticket Ticket[any]
}

// Result 业务作用：从已发送的批次中取得当前条目的精确原子结算回执。
// 参数说明：无。
// 返回：已发送条目的结果或拒绝；未发送和回执未知是不同状态。
func (t NonceCounterTicket[T]) Result() (NonceCounterReceipt[T], error) {
	raw, err := t.ticket.Result()
	if err != nil {
		if t.ticket.state != nil && *t.ticket.state == stFlushed {
			// 即使只有当前命令报告 Lua 错误，也可能已经持久化部分效果。
			err = &NedisError{Kind: KindExecutionUnknown, Msg: "nonce 计数回执未知，请在保证窗口内使用原 nonce", Wrapped: err}
		}
		return NonceCounterReceipt[T]{}, err
	}
	return decodeNonceReceipt[T](raw)
}

// queueNonceCounter 业务作用：以原账本协议构造每条流水线命令，避免传输异常后透明重发。
// 参数说明：
//   - ctx：入队后触发滚动发送时使用的上下文。
//   - session：原计数布局上的单调用方批会话。
//   - operation：计数结构与方向。
//   - key：业务计数键。
//   - member：结构内的字段或成员，String 时为空。
//   - delta：提交给 Redis 的数值文本。
//   - nonce：重试时保持原值的业务身份。
//
// 返回：逐命令回执；本地校验失败不进入 Redis 命令队列。
func queueNonceCounter[T int64 | float64](ctx context.Context, session *NonceCounterSession, operation nonceCounterOperation, key, member, delta, nonce string) NonceCounterTicket[T] {
	if ctx == nil || session == nil || session.session == nil || session.session.executed {
		return NonceCounterTicket[T]{ticket: errTicket[any](newErr(KindConfig, "nonce 流水线未准备、已结束或缺少上下文"))}
	}
	if err := ctx.Err(); err != nil {
		return NonceCounterTicket[T]{ticket: errTicket[any](err)}
	}
	call, err := session.counter.invocation(operation, key, member, delta, nonce)
	if err != nil {
		return NonceCounterTicket[T]{ticket: errTicket[any](err)}
	}
	args := make([]any, 0, 3+len(call.keys)+len(call.args))
	args = append(args, "eval", call.script, len(call.keys))
	bytes := len(call.script) + len(member) + len(delta) + 128
	for _, key := range call.keys {
		args = append(args, key)
		bytes += len(key)
	}
	args = append(args, call.args...)
	command := redis.NewCmd(ctx, args...)
	command.SetFirstKeyPos(3)
	if err := session.session.prepare(bytes).Process(ctx, redisCommandOnce{Cmd: command}); err != nil {
		return NonceCounterTicket[T]{ticket: errTicket[any](err)}
	}
	return NonceCounterTicket[T]{ticket: addTicket[any](session.session, ctx, command)}
}

// IncrBy 业务作用：按原 nonce 原子增加 String 整数计数。
// 参数说明：
//   - ctx：本次 Redis 调用的上下文和期限。
//   - key：目标计数键。
//   - delta：首次执行使用的有效步长。
//   - nonce：重放保持一致的业务事件标识。
//
// 返回：本次状态及首次精确值；拒绝或未能确认的执行返回错误。
func (c *NonceCounter) IncrBy(ctx context.Context, key, nonce string, delta int64) (NonceCounterReceipt[int64], error) {
	return applyNonceCounter[int64](ctx, c, nonceStringIncr, key, "", strconv.FormatInt(delta, 10), nonce)
}

// DecrBy 业务作用：按原 nonce 原子减少 String 整数计数。
// 参数说明：
//   - ctx：本次 Redis 调用的上下文和期限。
//   - key：目标计数键。
//   - delta：首次执行使用的有效步长。
//   - nonce：重放保持一致的业务事件标识。
//
// 返回：本次状态及首次精确值；拒绝或未能确认的执行返回错误。
func (c *NonceCounter) DecrBy(ctx context.Context, key, nonce string, delta int64) (NonceCounterReceipt[int64], error) {
	return applyNonceCounter[int64](ctx, c, nonceStringDecr, key, "", strconv.FormatInt(delta, 10), nonce)
}

// HIncrBy 业务作用：按原 nonce 原子增加 Hash 字段的整数计数。
// 参数说明：
//   - ctx：本次 Redis 调用的上下文和期限。
//   - key：目标计数键。
//   - field：原始字段字节，参与判重。
//   - delta：首次执行使用的有效步长。
//   - nonce：重放保持一致的业务事件标识。
//
// 返回：本次状态及首次精确值；拒绝或未能确认的执行返回错误。
func (c *NonceCounter) HIncrBy(ctx context.Context, key, field, nonce string, delta int64) (NonceCounterReceipt[int64], error) {
	return applyNonceCounter[int64](ctx, c, nonceHashIncr, key, field, strconv.FormatInt(delta, 10), nonce)
}

// HDecrBy 业务作用：按原 nonce 原子减少 Hash 字段的整数计数。
// 参数说明：
//   - ctx：本次 Redis 调用的上下文和期限。
//   - key：目标计数键。
//   - field：原始字段字节，参与判重。
//   - delta：首次执行使用的有效步长。
//   - nonce：重放保持一致的业务事件标识。
//
// 返回：本次状态及首次精确值；拒绝或未能确认的执行返回错误。
func (c *NonceCounter) HDecrBy(ctx context.Context, key, field, nonce string, delta int64) (NonceCounterReceipt[int64], error) {
	return applyNonceCounter[int64](ctx, c, nonceHashDecr, key, field, strconv.FormatInt(delta, 10), nonce)
}

// ZIncrBy 业务作用：按原 nonce 原子增加 ZSet 成员的分数。
// 参数说明：
//   - ctx：本次 Redis 调用的上下文和期限。
//   - key：目标计数键。
//   - member：原始成员字节，参与判重。
//   - delta：首次执行使用的有效步长。
//   - nonce：重放保持一致的业务事件标识。
//
// 返回：本次状态及首次精确值；拒绝或未能确认的执行返回错误。
func (c *NonceCounter) ZIncrBy(ctx context.Context, key, member, nonce string, delta float64) (NonceCounterReceipt[float64], error) {
	return applyNonceCounter[float64](ctx, c, nonceZSetIncr, key, member, strconv.FormatFloat(delta, 'g', -1, 64), nonce)
}

// IncrBy 业务作用：将按原 nonce 增加 String 整数计数的操作入队。
// 参数说明：
//   - ctx：入队触发分段发送时使用的期限。
//   - key：目标计数键。
//   - delta：首次执行使用的有效步长。
//   - nonce：重放保持一致的业务事件标识。
//
// 返回：各条独立的回执；执行相应分段后可读首次值或拒绝。
func (c *NonceCounterSession) IncrBy(ctx context.Context, key, nonce string, delta int64) NonceCounterTicket[int64] {
	return queueNonceCounter[int64](ctx, c, nonceStringIncr, key, "", strconv.FormatInt(delta, 10), nonce)
}

// DecrBy 业务作用：将按原 nonce 减少 String 整数计数的操作入队。
// 参数说明：
//   - ctx：入队触发分段发送时使用的期限。
//   - key：目标计数键。
//   - delta：首次执行使用的有效步长。
//   - nonce：重放保持一致的业务事件标识。
//
// 返回：各条独立的回执；执行相应分段后可读首次值或拒绝。
func (c *NonceCounterSession) DecrBy(ctx context.Context, key, nonce string, delta int64) NonceCounterTicket[int64] {
	return queueNonceCounter[int64](ctx, c, nonceStringDecr, key, "", strconv.FormatInt(delta, 10), nonce)
}

// HIncrBy 业务作用：将按原 nonce 增加 Hash 字段的整数计数的操作入队。
// 参数说明：
//   - ctx：入队触发分段发送时使用的期限。
//   - key：目标计数键。
//   - field：原始字段字节，参与判重。
//   - delta：首次执行使用的有效步长。
//   - nonce：重放保持一致的业务事件标识。
//
// 返回：各条独立的回执；执行相应分段后可读首次值或拒绝。
func (c *NonceCounterSession) HIncrBy(ctx context.Context, key, field, nonce string, delta int64) NonceCounterTicket[int64] {
	return queueNonceCounter[int64](ctx, c, nonceHashIncr, key, field, strconv.FormatInt(delta, 10), nonce)
}

// HDecrBy 业务作用：将按原 nonce 减少 Hash 字段的整数计数的操作入队。
// 参数说明：
//   - ctx：入队触发分段发送时使用的期限。
//   - key：目标计数键。
//   - field：原始字段字节，参与判重。
//   - delta：首次执行使用的有效步长。
//   - nonce：重放保持一致的业务事件标识。
//
// 返回：各条独立的回执；执行相应分段后可读首次值或拒绝。
func (c *NonceCounterSession) HDecrBy(ctx context.Context, key, field, nonce string, delta int64) NonceCounterTicket[int64] {
	return queueNonceCounter[int64](ctx, c, nonceHashDecr, key, field, strconv.FormatInt(delta, 10), nonce)
}

// ZIncrBy 业务作用：将按原 nonce 增加 ZSet 成员的分数的操作入队。
// 参数说明：
//   - ctx：入队触发分段发送时使用的期限。
//   - key：目标计数键。
//   - member：原始成员字节，参与判重。
//   - delta：首次执行使用的有效步长。
//   - nonce：重放保持一致的业务事件标识。
//
// 返回：各条独立的回执；执行相应分段后可读首次值或拒绝。
func (c *NonceCounterSession) ZIncrBy(ctx context.Context, key, member, nonce string, delta float64) NonceCounterTicket[float64] {
	return queueNonceCounter[float64](ctx, c, nonceZSetIncr, key, member, strconv.FormatFloat(delta, 'g', -1, 64), nonce)
}
