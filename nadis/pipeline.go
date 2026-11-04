package nadis

// ============================================================================
// pipeline.go —— 显式 Pipeline 会话（typed ticket + 滚动 auto-flush），over
// go-redis 的 Pipeliner。忠实移植 Rust nedis 的 PipelineSession 语义。
//
// 模型（对照 Rust src/pipeline.rs PipelineSession）：
//   · Session = 单调用方本地 buffer，无共享生产者；攒够一段（条数 / 字节阈值）即
//     **滚动 auto-flush**——seal 当前段并立刻发出，会话续接，永不报错。
//   · **保序**：Go 没有 async runtime，不做 Rust 那套「段级链式 spawn」；这里改用
//     **同步顺序 flush**——段内由 go-redis 的 Pipeliner.Exec（单连接单批）保证按入队
//     顺序，段间由「按 seal 顺序串行调用 Exec」保证。比 Rust 的链式 spawn 更简单且
//     同样严格保序（见 flushSegment）。
//   · **typed ticket**：每条入队命令返回一个 Ticket[T]，内部持有该命令对应的
//     go-redis Cmder（*StringCmd / *IntCmd …）。Execute 后 go-redis 已就地填好结果，
//     Ticket.Result() 直接从该 Cmder 读强类型值（见 Ticket）。
//   · **未 Execute 即丢弃**：Go 无 Drop，无法像 Rust 那样在 Drop 时告警/置 NotSent。
//     改成显式 Execute(ctx)。未调用 Execute 的会话**不会自动发送**：已 auto-flush 的
//     段确实已落库（不可撤），但当前未满段从未发出——其 Ticket.Result() 返回
//     KindNotExecuted（确定未发，可安全重发）。见「无 Drop 的处置」一节与 ticket 状态机。
//   · **失败语义**：Execute/flush 期间传输层错误（写出后断线等）→ 整段未确认命令统一
//     KindExecutionUnknown（命令可能已执行，不可盲目重试非幂等命令）；单命令的确定性
//     服务端错误（WRONGTYPE 等）只污染该命令自己的 Ticket，不影响同段其它命令。
// ============================================================================

import (
	"context"
	"encoding/json"
	"time"

	"github.com/redis/go-redis/v9"
)

// 滚动 auto-flush 段阈值（对照 Rust PipelineCfg.session_max_commands / session_max_bytes）。
const (
	// defaultSegmentMaxCommands 单段最大命令数：攒够立即 seal 后发出（正好 N 条即提交，
	// 对照 Rust「exact-1000 即提交」，入队后判断）。
	defaultSegmentMaxCommands = 1000
	// defaultSegmentMaxBytes 单段最大参数字节：累计达阈值立即 seal（防单段巨 pipeline）。
	defaultSegmentMaxBytes = 4 * 1024 * 1024 // 4MB
)

// ticketState 是 Ticket 的内部状态（对照 Rust TicketErr 的几种形态）。
type ticketState int

const (
	// stPending 命令已入队但会话尚未对其所在段做 flush/Execute——结果未就绪。
	stPending ticketState = iota
	// stFlushed 命令所在段已成功发出且 go-redis 已就地填好该 Cmder——从 Cmder 取结果。
	stFlushed
	// stUnknown 该段传输失败（写出后断线 / 响应异常）——命令可能已执行，KindExecutionUnknown。
	stUnknown
	// stNotExecuted 会话未 Execute 即丢弃，该命令确定未发送——KindNotExecuted（可安全重发）。
	stNotExecuted
	// stReady 空集合短路预置结果（h_del([])/mget([]) 等），不发 Redis，直接给定值。
	stReady
)

// Ticket 是单条入队命令的类型化回执（对照 Rust Ticket<T>）。
//
// typed ticket 怎么取结果：入队时把 go-redis 返回的具体 Cmder（如 *redis.StringCmd）
// 存进 cmder；该 Cmder 与底层 pipeline 共享同一对象，flush 段的 Exec 会就地把结果/错误
// 填进去。Execute 之后调用 Result()，extract 闭包从 cmder 读出强类型 T。空集合短路时
// cmder 为 nil，直接返回预置的 ready 值。
type Ticket[T any] struct {
	cmder    redis.Cmder  // 该命令在 pipeline 中的 Cmder（stReady 时为 nil）
	state    *ticketState // 指向会话/段共享的状态指针——flush 时整段一次性翻转
	ready    T            // stReady 预置值
	readyErr error        // stReady 预置错误（入队前已知确定性失败时非 nil，如 PublishStream 参数非法）
}

// Result 取本命令的强类型结果（必须在 Execute 之后调用）。
//
// 状态机（对照 Rust Ticket::await_result 的各分支）：
//   - stReady：空集合短路，直接返回预置值，从不触网。
//   - stPending：会话未 Execute 即丢弃且本命令在「未发出的最后一段」——KindNotExecuted。
//   - stNotExecuted：同上（显式置位）。
//   - stUnknown：所在段传输失败——KindExecutionUnknown（命令可能已执行）。
//   - stFlushed：段已成功发出——从 cmder 读结果；若 cmder 自身带服务端确定性错误
//     （WRONGTYPE 等），extract 会返回该 error（不污染同段其它 ticket）。
func (t Ticket[T]) Result() (T, error) {
	var zero T
	if t.state == nil {
		// 不应发生：所有非 ready ticket 都带 state 指针。
		return zero, newErr(KindNotExecuted, "ticket 未初始化")
	}
	switch *t.state {
	case stReady:
		// 空集合短路返回预置值；若入队前已知确定性失败（readyErr 非 nil，如 PublishStream
		// 参数非法 / 序列化失败），返回该错误。
		if t.readyErr != nil {
			return zero, t.readyErr
		}
		return t.ready, nil
	case stPending, stNotExecuted:
		// 会话未 Execute 即丢弃 → 该段确定未发送，可安全重建重发。
		return zero, newErr(KindNotExecuted, "会话未 Execute（或该命令所在段未发出），命令确定未发送")
	case stUnknown:
		// 写出后断线：命令可能已执行，框架不透明重试非幂等命令。
		return zero, newErr(KindExecutionUnknown, "pipeline 段传输失败，命令可能已执行")
	case stFlushed:
		return extractResult[T](t.cmder)
	default:
		return zero, newErr(KindNotExecuted, "ticket 状态异常")
	}
}

// Session 是显式批会话（对照 Rust PipelineSession）。client.NewPipeline() 创建，
// 入队若干命令后 Execute(ctx) 收尾。**单调用方顺序攒批 + 滚动 flush**，非并发安全。
//
// 滚动 auto-flush（对照 Rust pipelineAutoFlush，用户 2026-06-18 拍板）：入队后当前段达
// segMaxCommands 条或 segMaxBytes 字节即立即 seal 发出（入队后判断，exact-N 即提交），
// 会话继续接收——永不报错。各段按 seal 顺序串行 flush 严格保序（见 flushSegment）。
//
// ⚠ 无 Drop：Go 无析构。未调用 Execute 的会话，已 auto-flush 段=已提交（不可撤），但
// 当前未满段从未发出——这些 Ticket.Result() 返回 KindNotExecuted。不像 Rust 能在 Drop
// 时 warn 告警，调用方须自行保证调用 Execute。
type Session struct {
	client redis.UniversalClient
	pipe   redis.Pipeliner // 当前正在攒批的段（go-redis Pipeliner，惰性创建）
	// curState 当前段共享的状态指针：flush 该段时一次性翻转所有本段 ticket 的状态。
	curState *ticketState
	count    int  // 当前段已入队命令数
	bytes    int  // 当前段已入队参数字节（估算）
	executed bool // 是否已调用 Execute

	segMaxCommands int
	segMaxBytes    int
}

// NewPipeline 在 client 上创建一个显式批会话（对照 Rust RedisClient::pipeline）。
func NewPipeline(client redis.UniversalClient) *Session {
	return &Session{
		client:         client,
		segMaxCommands: defaultSegmentMaxCommands,
		segMaxBytes:    defaultSegmentMaxBytes,
	}
}

// ensureSegment 惰性创建当前段（go-redis 的 Pipeline()）及其共享状态指针。
func (s *Session) ensureSegment() {
	if s.pipe == nil {
		s.pipe = s.client.Pipeline()
		st := stPending
		s.curState = &st
		s.count = 0
		s.bytes = 0
	}
}

// rollIfFull 在入队后判断当前段是否已满，满则滚动 flush（**入队后**判断 = exact-N 即提交，
// 对照 Rust 第 N 条入队后即 seal，避免 off-by-one）。flush 失败也不向调用方报错（auto-flush
// 永不报错语义）；失败时该段 ticket 经 curState 置 Unknown，由各自 Result() 暴露。
func (s *Session) rollIfFull(ctx context.Context) {
	if s.count >= s.segMaxCommands || s.bytes >= s.segMaxBytes {
		s.flushSegment(ctx)
	}
}

// flushSegment seal 当前段并**同步发出**（滚动 auto-flush 的核心；保序的关键）。
//
// 保序：go-redis 的 Pipeliner.Exec 把本段所有命令作为单批在单连接上一次写出、按入队顺序
// 返回结果——段内严格有序。段间由于本函数是同步顺序调用（段 N flush 返回后才会 flush 段
// N+1），故跨段也严格按 seal 顺序落库。比 Rust 的「段级链式 spawn」更直接，无需 await 链。
//
// flush 后把当前段状态指针从 stPending 翻成 stFlushed（或传输失败时 stUnknown），并清空
// 当前段，会话续接新段。空段直接返回（空命令短路：不发请求）。
func (s *Session) flushSegment(ctx context.Context) {
	if s.pipe == nil || s.count == 0 {
		return
	}
	st := s.curState
	_, err := s.pipe.Exec(ctx)
	// go-redis 的 Exec：返回的 error 是「最后一个命令级 error」聚合。redis.Nil 不算传输失败
	// （某条 GET 未命中等），属正常；真正的传输层错误（连接断/超时）才置整段 Unknown。
	// 各 Cmder 已就地填好（成功值或自身的命令级 error）——单命令确定性失败只在该 Cmder 上，
	// 由 extract 读出，不污染同段其它 ticket。
	if err != nil && isTransportFailure(err) {
		// 写出后断线 / 传输异常：整段命令可能已执行 → KindExecutionUnknown。
		*st = stUnknown
	} else {
		*st = stFlushed
	}
	// 清空当前段，会话续接（下次入队 ensureSegment 重建）。
	s.pipe = nil
	s.curState = nil
	s.count = 0
	s.bytes = 0
}

// isTransportFailure 判断 go-redis Exec 的聚合 error 是否为传输层失败（应整段判 Unknown）。
// redis.Nil（key 不存在）是正常结果不算；其余按 error.go 的 redisIsTransient 判定连接/超时类。
// 注意：服务端确定性命令错误（WRONGTYPE 等）也不在此——那是单命令级，已在各 Cmder 上，
// 不应把整段判成 Unknown（对照 Rust：Value::ServerError 逐槽位内联，不污染整批）。
func isTransportFailure(err error) bool {
	if err == nil || err == redis.Nil {
		return false
	}
	return redisIsTransient(err)
}

// enqueueByte 估算一段 []byte 参数的字节数（协议开销忽略）。
func (s *Session) addBytes(n int) { s.bytes += n }

// Execute 收尾会话（对照 Rust execute）：发出最后一段未满批。已 auto-flush 的各段在入队
// 期间已发出，这里只处理当前残余段。
//
// 空会话短路（对照 Rust 空 session execute 不报错返回空 + Java bug 修复「空命令短路」）：
// 整个会话从未入队任何命令时，pipe 为 nil，**不发任何请求**，直接返回 nil（不报错、不触网）。
//
// 返回的 error 聚合最后一段的批级传输状态（传输失败返回 KindExecutionUnknown）；单命令
// 确定性失败不进此返回值，仍经各自 Ticket.Result() 获取。
func (s *Session) Execute(ctx context.Context) error {
	s.executed = true
	// 空会话短路：从未入队（pipe==nil 且无残段）→ 不发请求，返回 nil。
	if s.pipe == nil || s.count == 0 {
		return nil
	}
	st := s.curState
	_, err := s.pipe.Exec(ctx)
	s.pipe = nil
	s.curState = nil
	s.count = 0
	s.bytes = 0
	if err != nil && isTransportFailure(err) {
		*st = stUnknown
		return newErr(KindExecutionUnknown, "pipeline Execute 最后一段传输失败，命令可能已执行")
	}
	*st = stFlushed
	return nil
}

// add 是所有 typed helper 的底座：把命令入队当前段，构造对应类型的 Ticket，并在入队后
// 判断是否滚动 flush。estBytes 是该命令参数的估算字节（用于字节阈值滚动）。
//
// 关键：enqueueFn 在「调用 go-redis pipeline 方法（如 pipe.Get）」时返回的 Cmder 已与
// 该段 pipeline 绑定；之后无论本段是否被 flushSegment 取走发出，Cmder 都会被就地填好。
// extract 闭包负责把 Cmder 读成强类型 T。
// prepare 确保段就绪，并累加配额计数。
func (s *Session) prepare(estBytes int) redis.Pipeliner {
	s.ensureSegment()
	s.count++
	s.bytes += estBytes
	return s.pipe
}

// addTicket 构造 Ticket 并执行滚动 flush 检查。
func addTicket[T any](s *Session, ctx context.Context, cmder redis.Cmder) Ticket[T] {
	t := Ticket[T]{cmder: cmder, state: s.curState}
	// 入队后判断滚动 flush（exact-N 即提交）。注意：flush 后 s.curState 变了，但 t.state
	// 已指向 flush 的那个段的状态指针，flush 会把它翻成 stFlushed/stUnknown，Result 正常。
	s.rollIfFull(ctx)
	return t
}

// readyTicket 构造空集合短路的预置结果 ticket（对照 Rust Ticket::ready）：不入队、不触网、
// 不占段配额，Result() 立即返回 v。
func readyTicket[T any](v T) Ticket[T] {
	st := stReady
	return Ticket[T]{state: &st, ready: v}
}

// ─────────────────────── 常用 typed helper ───────────────────────
// 每个 helper 调 go-redis 对应方法拿 Cmder，并给出 extract 闭包读强类型结果。

// Set 写入字符串值（go-redis SET，无过期）。
func (s *Session) Set(ctx context.Context, key string, val any) Ticket[string] {
	c := s.prepare(len(key)+8).Set(ctx, key, val, 0)
	return addTicket[string](s, ctx, c)
}

// Get 读字符串值（go-redis GET）。key 不存在时 Result() 返回 redis.Nil error。
func (s *Session) Get(ctx context.Context, key string) Ticket[string] {
	c := s.prepare(len(key)).Get(ctx, key)
	return addTicket[string](s, ctx, c)
}

// Del 删除单 key，返回删除数。
func (s *Session) Del(ctx context.Context, key string) Ticket[int64] {
	c := s.prepare(len(key)).Del(ctx, key)
	return addTicket[int64](s, ctx, c)
}

// IncrBy 自增 delta，返回自增后的值（顺序场景常用：依赖前一条结果）。
func (s *Session) IncrBy(ctx context.Context, key string, delta int64) Ticket[int64] {
	c := s.prepare(len(key)+8).IncrBy(ctx, key, delta)
	return addTicket[int64](s, ctx, c)
}

// HSet 设置单个 hash field，返回新建字段数。
func (s *Session) HSet(ctx context.Context, key, field string, val any) Ticket[int64] {
	c := s.prepare(len(key)+len(field)+8).HSet(ctx, key, field, val)
	return addTicket[int64](s, ctx, c)
}

// HGet 读单个 hash field。
func (s *Session) HGet(ctx context.Context, key, field string) Ticket[string] {
	c := s.prepare(len(key)+len(field)).HGet(ctx, key, field)
	return addTicket[string](s, ctx, c)
}

// HDel 删除多个 hash field，返回删除数。
//
// 【Java 语义 bug 修复 #5：空命令短路】fields 为空时**不发非法空 HDEL**，直接短路返回 0
// （对照 Rust Ticket::ready(Int(0))），不占段配额、不触网。
func (s *Session) HDel(ctx context.Context, key string, fields ...string) Ticket[int64] {
	if len(fields) == 0 {
		return readyTicket[int64](0)
	}
	est := len(key)
	for _, f := range fields {
		est += len(f)
	}
	c := s.prepare(est).HDel(ctx, key, fields...)
	return addTicket[int64](s, ctx, c)
}

// MGet 批量读多 key（⚠ cluster 跨 slot → CROSSSLOT）。
//
// 【Java 语义 bug 修复 #5：空命令短路】keys 为空时短路返回空切片（对照 Rust ready(Array([]))），
// 不发非法空 MGET。
func (s *Session) MGet(ctx context.Context, keys ...string) Ticket[[]any] {
	if len(keys) == 0 {
		return readyTicket[[]any](nil)
	}
	est := 0
	for _, k := range keys {
		est += len(k)
	}
	c := s.prepare(est).MGet(ctx, keys...)
	return addTicket[[]any](s, ctx, c)
}

// MSet 原生 MSET（单命令原子多写）。⚠ cluster 下所有 key **须同 slot**，否则 CROSSSLOT。
//
// 【Java 语义 bug 修复 #4：mset 语义】这里是 **Redis 原生 MSET**，pairs 须是
// key1,val1,key2,val2 … 交替形式（与 go-redis 一致）。注意它**不等价** Java 的
// multiSet(Map)——后者把每对拆成独立 SET（见 MSetSplit）。空 pairs 短路 no-op。
func (s *Session) MSet(ctx context.Context, pairs ...any) Ticket[string] {
	if len(pairs) == 0 {
		return readyTicket[string]("")
	}
	c := s.prepare(len(pairs)*8).MSet(ctx, pairs...)
	return addTicket[string](s, ctx, c)
}

// MSetSplit 对齐 Java multiSet(Map)：逐对入队**独立 SET**，返回每对各自的 Ticket。
// cluster 下各 SET 按自身 key 的 slot 路由（**不会 CROSSSLOT**）。空 → 空切片。
// （对照 Rust multi_set_split，复刻 Java mset 真实语义的另一半。）
func (s *Session) MSetSplit(ctx context.Context, pairs map[string]any) []Ticket[string] {
	tickets := make([]Ticket[string], 0, len(pairs))
	for k, v := range pairs {
		tickets = append(tickets, s.Set(ctx, k, v))
	}
	return tickets
}

// Expire 相对过期。
//
// 【Java 语义 bug 修复 #2：expire 用毫秒】对照 Rust expire → PEXPIRE（毫秒），与 Java
// LettucePipeline.expire(key, millis)（OP_EXPIRE→pexpire）同源。此前 Java 实现误用秒级
// EXPIRE 放大 1000×。入参直接取毫秒消除单位歧义，下发 PEXPIRE（go-redis 的 PExpire，单位
// 是 time.Duration，这里把毫秒数转成 Duration）。
func (s *Session) Expire(ctx context.Context, key string, ttlMillis int64) Ticket[bool] {
	pipe := s.prepare(len(key) + 8)
	// PExpire 下发 PEXPIRE <ms>（毫秒精度），非 EXPIRE（秒）。
	c := pipe.PExpire(ctx, key, durationFromMillis(ttlMillis))
	return addTicket[bool](s, ctx, c)
}

// SetTTL 带过期写：SET key val PX ttl_ms（毫秒过期，复刻 expire 毫秒语义）。
func (s *Session) SetTTL(ctx context.Context, key string, val any, ttlMillis int64) Ticket[string] {
	c := s.prepare(len(key)+8).Set(ctx, key, val, durationFromMillis(ttlMillis))
	return addTicket[string](s, ctx, c)
}

// XAdd 向 stream 追加一条 entry（id 用 "*" 自动生成），返回 entry ID。
func (s *Session) XAdd(ctx context.Context, stream string, values map[string]any) Ticket[string] {

	est := len(stream)
	for k := range values {
		est += len(k) + 8
	}
	c := s.prepare(est).XAdd(ctx, &redis.XAddArgs{Stream: stream, Values: values})
	return addTicket[string](s, ctx, c)
}

// XTrimMaxLen XTRIM MAXLEN（**精确**）→ 删除数。
//
// 【Java 语义 bug 修复 #1：xTrim 精确裁剪】对照 Rust x_trim_maxlen（无 `~`），与 Java
// xTrimMaxlen 同源（c.xtrim(s, l)，精确）。此前误用 `~` 近似裁剪，小 stream 完全不裁。
// go-redis 的 XTrimMaxLen 对应精确 XTRIM MAXLEN <n>。
func (s *Session) XTrimMaxLen(ctx context.Context, stream string, maxLen int64) Ticket[int64] {
	c := s.prepare(len(stream)+8).XTrimMaxLen(ctx, stream, maxLen)
	return addTicket[int64](s, ctx, c)
}

// XTrimMaxLenApprox XTRIM MAXLEN ~ <n>（**近似**，吞吐优先）。需要精确条数用 XTrimMaxLen。
// （对照 Rust x_trim_maxlen_approx；近似/精确两套并存，避免误用。）
func (s *Session) XTrimMaxLenApprox(ctx context.Context, stream string, maxLen int64) Ticket[int64] {
	c := s.prepare(len(stream)+8).XTrimMaxLenApprox(ctx, stream, maxLen, 0)
	return addTicket[int64](s, ctx, c)
}

// Publish Redis Pub/Sub PUBLISH → 收到的订阅者数。
//
// 【Java 语义 bug 修复 #3：publish 语义】对照 Rust publish_channel：这是**原生 Pub/Sub
// PUBLISH**。**注意区分** Java 的 publish(stream, [event,] message)——那是**业务 Stream
// 事件**（内部走 xAdd + envelope），不是 Pub/Sub。要发业务 Stream 事件请用 XAdd（原生
// Stream）。把两者混为一谈正是 Java 端的语义坑，这里显式分开。
func (s *Session) Publish(ctx context.Context, channel string, message any) Ticket[int64] {
	c := s.prepare(len(channel)+8).Publish(ctx, channel, message)
	return addTicket[int64](s, ctx, c)
}

// Eval 入队 EVAL（KEYS 同槽要求由调用方保证）。
func (s *Session) Eval(ctx context.Context, script string, keys []string, args ...any) Ticket[any] {
	c := s.prepare(len(script)+len(keys)*8).Eval(ctx, script, keys, args...)
	return addTicket[any](s, ctx, c)
}

// ═══════════════════════════ 补齐：list 族 ═══════════════════════════
// 对照 Rust l_push/r_push/l_pop/r_pop/l_range/l_rem/l_trim/l_len/l_index/l_set。
// go-redis Pipeliner：LPush/RPush/LRem/LLen → *IntCmd；LPop/RPop/LIndex → *StringCmd；
// LRange → *StringSliceCmd；LTrim/LSet → *StatusCmd。

// LPush LPUSH（单值/多值）→ push 后长度（go-redis LPush 返回 *IntCmd）。
// 空 vals 短路：不发非法空 LPUSH，返回 0 哨兵（对照 Rust l_push_multi 空短路）。
func (s *Session) LPush(ctx context.Context, key string, vals ...any) Ticket[int64] {
	if len(vals) == 0 {
		return readyTicket[int64](0)
	}
	c := s.prepare(len(key)+len(vals)*8).LPush(ctx, key, vals...)
	return addTicket[int64](s, ctx, c)
}

// RPush RPUSH（单值/多值）→ push 后长度。空 vals 短路返回 0。
func (s *Session) RPush(ctx context.Context, key string, vals ...any) Ticket[int64] {
	if len(vals) == 0 {
		return readyTicket[int64](0)
	}
	c := s.prepare(len(key)+len(vals)*8).RPush(ctx, key, vals...)
	return addTicket[int64](s, ctx, c)
}

// LPop LPOP（单个）。空表时 Result() 返回 redis.Nil。go-redis LPop → *StringCmd。
func (s *Session) LPop(ctx context.Context, key string) Ticket[string] {
	c := s.prepare(len(key)).LPop(ctx, key)
	return addTicket[string](s, ctx, c)
}

// RPop RPOP（单个）。
func (s *Session) RPop(ctx context.Context, key string) Ticket[string] {
	c := s.prepare(len(key)).RPop(ctx, key)
	return addTicket[string](s, ctx, c)
}

// LRange LRANGE → 元素切片（go-redis LRange → *StringSliceCmd）。
func (s *Session) LRange(ctx context.Context, key string, start, stop int64) Ticket[[]string] {
	c := s.prepare(len(key)+16).LRange(ctx, key, start, stop)
	return addTicket[[]string](s, ctx, c)
}

// LRem LREM（count 0=全删，>0 头向尾，<0 尾向头）→ 删除数（*IntCmd）。
func (s *Session) LRem(ctx context.Context, key string, count int64, val any) Ticket[int64] {
	c := s.prepare(len(key)+8).LRem(ctx, key, count, val)
	return addTicket[int64](s, ctx, c)
}

// LTrim LTRIM（*StatusCmd，返回 OK）。
func (s *Session) LTrim(ctx context.Context, key string, start, stop int64) Ticket[string] {
	c := s.prepare(len(key)+16).LTrim(ctx, key, start, stop)
	return addTicket[string](s, ctx, c)
}

// LLen LLEN → 列表长度（*IntCmd）。
func (s *Session) LLen(ctx context.Context, key string) Ticket[int64] {
	c := s.prepare(len(key)).LLen(ctx, key)
	return addTicket[int64](s, ctx, c)
}

// LIndex LINDEX → 指定下标元素（越界时 Result() 返回 redis.Nil）。*StringCmd。
func (s *Session) LIndex(ctx context.Context, key string, index int64) Ticket[string] {
	c := s.prepare(len(key)+8).LIndex(ctx, key, index)
	return addTicket[string](s, ctx, c)
}

// LSet LSET（*StatusCmd，返回 OK；空表/越界为命令级 error，污染本 ticket）。
func (s *Session) LSet(ctx context.Context, key string, index int64, val any) Ticket[string] {
	c := s.prepare(len(key)+8).LSet(ctx, key, index, val)
	return addTicket[string](s, ctx, c)
}

// ═══════════════════════════ 补齐：set 族 ═══════════════════════════
// 对照 Rust s_add/s_rem/s_members/s_is_member/s_card/s_pop。
// go-redis：SAdd/SRem/SCard → *IntCmd；SMembers → *StringSliceCmd；SIsMember → *BoolCmd；
// SPop → *StringCmd。

// SAdd SADD（单/多 member）→ 新增数（*IntCmd）。空 members 短路返回 0。
func (s *Session) SAdd(ctx context.Context, key string, members ...any) Ticket[int64] {
	if len(members) == 0 {
		return readyTicket[int64](0)
	}
	c := s.prepare(len(key)+len(members)*8).SAdd(ctx, key, members...)
	return addTicket[int64](s, ctx, c)
}

// SRem SREM（单/多 member）→ 删除数（*IntCmd）。空 members 短路返回 0。
func (s *Session) SRem(ctx context.Context, key string, members ...any) Ticket[int64] {
	if len(members) == 0 {
		return readyTicket[int64](0)
	}
	c := s.prepare(len(key)+len(members)*8).SRem(ctx, key, members...)
	return addTicket[int64](s, ctx, c)
}

// SMembers SMEMBERS → member 切片（*StringSliceCmd）。
func (s *Session) SMembers(ctx context.Context, key string) Ticket[[]string] {
	c := s.prepare(len(key)).SMembers(ctx, key)
	return addTicket[[]string](s, ctx, c)
}

// SIsMember SISMEMBER → 是否成员（*BoolCmd）。
func (s *Session) SIsMember(ctx context.Context, key string, member any) Ticket[bool] {
	c := s.prepare(len(key)+8).SIsMember(ctx, key, member)
	return addTicket[bool](s, ctx, c)
}

// SCard SCARD → 集合基数（*IntCmd）。
func (s *Session) SCard(ctx context.Context, key string) Ticket[int64] {
	c := s.prepare(len(key)).SCard(ctx, key)
	return addTicket[int64](s, ctx, c)
}

// SPop SPOP（单个）。空集时 Result() 返回 redis.Nil。*StringCmd。
func (s *Session) SPop(ctx context.Context, key string) Ticket[string] {
	c := s.prepare(len(key)).SPop(ctx, key)
	return addTicket[string](s, ctx, c)
}

// ═══════════════════════════ 补齐：zset 族 ═══════════════════════════
// 对照 Rust z_add/z_rem/z_score/z_range_by_score/z_rev_range_by_score/z_range(按 rank)/
// z_rem_range_by_score/z_rem_range(按 rank)/z_card/z_incr_by。
// go-redis：ZAdd/ZRem/ZRemRangeByScore/ZRemRangeByRank/ZCard → *IntCmd；ZScore/ZIncrBy → *FloatCmd；
// ZRangeByScore/ZRevRangeByScore/ZRange → *StringSliceCmd。

// ZAdd ZADD（单 member + score）→ 新增数（*IntCmd）。go-redis 用 redis.Z{Score,Member}。
func (s *Session) ZAdd(ctx context.Context, key string, score float64, member any) Ticket[int64] {

	c := s.prepare(len(key)+16).ZAdd(ctx, key, redis.Z{Score: score, Member: member})
	return addTicket[int64](s, ctx, c)
}

// ZRem ZREM（单/多 member）→ 删除数（*IntCmd）。空 members 短路返回 0。
func (s *Session) ZRem(ctx context.Context, key string, members ...any) Ticket[int64] {
	if len(members) == 0 {
		return readyTicket[int64](0)
	}
	c := s.prepare(len(key)+len(members)*8).ZRem(ctx, key, members...)
	return addTicket[int64](s, ctx, c)
}

// ZScore ZSCORE → member 分数（不存在时 Result() 返回 redis.Nil）。*FloatCmd。
func (s *Session) ZScore(ctx context.Context, key string, member string) Ticket[float64] {
	c := s.prepare(len(key)+len(member)).ZScore(ctx, key, member)
	return addTicket[float64](s, ctx, c)
}

// ZIncrBy ZINCRBY → 增后分数（*FloatCmd）。
func (s *Session) ZIncrBy(ctx context.Context, key string, delta float64, member string) Ticket[float64] {
	c := s.prepare(len(key)+len(member)+8).ZIncrBy(ctx, key, delta, member)
	return addTicket[float64](s, ctx, c)
}

// ZCard ZCARD → 基数（*IntCmd）。
func (s *Session) ZCard(ctx context.Context, key string) Ticket[int64] {
	c := s.prepare(len(key)).ZCard(ctx, key)
	return addTicket[int64](s, ctx, c)
}

// ZRangeByRank ZRANGE（按 rank/下标）→ member 切片（*StringSliceCmd）。
// 对照 Rust z_range（按下标）；go-redis 方法名是 ZRange。
func (s *Session) ZRangeByRank(ctx context.Context, key string, start, stop int64) Ticket[[]string] {
	c := s.prepare(len(key)+16).ZRange(ctx, key, start, stop)
	return addTicket[[]string](s, ctx, c)
}

// ZRangeByScore ZRANGEBYSCORE（min/max 用 "(" "[" "-inf" "+inf" 字符串语法）→ member 切片。
// go-redis 用 *redis.ZRangeBy{Min,Max}，返回 *StringSliceCmd。
func (s *Session) ZRangeByScore(ctx context.Context, key, min, max string) Ticket[[]string] {

	c := s.prepare(len(key)+len(min)+len(max)).ZRangeByScore(ctx, key, &redis.ZRangeBy{Min: min, Max: max})
	return addTicket[[]string](s, ctx, c)
}

// ZRevRangeByScore ZREVRANGEBYSCORE（注意 max 在前）→ member 切片（*StringSliceCmd）。
// 对照 Rust z_rev_range_by_score；go-redis 的 ZRangeBy 仍用 {Min,Max} 字段（内部按 REV 命令排列）。
func (s *Session) ZRevRangeByScore(ctx context.Context, key, max, min string) Ticket[[]string] {

	c := s.prepare(len(key)+len(min)+len(max)).ZRevRangeByScore(ctx, key, &redis.ZRangeBy{Min: min, Max: max})
	return addTicket[[]string](s, ctx, c)
}

// ZRemRangeByScore ZREMRANGEBYSCORE → 删除数（*IntCmd；go-redis 接收 min/max 字符串）。
func (s *Session) ZRemRangeByScore(ctx context.Context, key, min, max string) Ticket[int64] {
	c := s.prepare(len(key)+len(min)+len(max)).ZRemRangeByScore(ctx, key, min, max)
	return addTicket[int64](s, ctx, c)
}

// ZRemRangeByRank ZREMRANGEBYRANK → 删除数（*IntCmd）。对照 Rust z_rem_range。
func (s *Session) ZRemRangeByRank(ctx context.Context, key string, start, stop int64) Ticket[int64] {
	c := s.prepare(len(key)+16).ZRemRangeByRank(ctx, key, start, stop)
	return addTicket[int64](s, ctx, c)
}

// ═══════════════════════════ 补齐：hash 扩展族 ═══════════════════════════
// 对照 Rust h_get_all/h_mget/h_m_set/h_incr_by/h_exists/h_keys/h_vals/h_len/h_expire。
// go-redis：HGetAll → *MapStringStringCmd；HMGet → *SliceCmd（[]any）；HSet(用作 HMSet) / HIncrBy / HLen → *IntCmd；
// HExists → *BoolCmd；HKeys/HVals → *StringSliceCmd。

// HGetAll HGETALL → field→value 映射（*MapStringStringCmd）。
func (s *Session) HGetAll(ctx context.Context, key string) Ticket[map[string]string] {
	c := s.prepare(len(key)).HGetAll(ctx, key)
	return addTicket[map[string]string](s, ctx, c)
}

// HMGet HMGET（多 field）→ 各 field 值（缺失为 nil）。*SliceCmd 返回 []any。
// 空 fields 短路返回 nil（对照 Rust h_mget 空短路返回空数组）。
func (s *Session) HMGet(ctx context.Context, key string, fields ...string) Ticket[[]any] {
	if len(fields) == 0 {
		return readyTicket[[]any](nil)
	}
	est := len(key)
	for _, f := range fields {
		est += len(f)
	}
	c := s.prepare(est).HMGet(ctx, key, fields...)
	return addTicket[[]any](s, ctx, c)
}

// HMSet HSET（多 field，= HMSET 语义）。对照 Rust h_m_set。pairs 为 key1,val1,... 交替。
// 空 pairs 短路 no-op（返回 0）。go-redis 的 HSet 接受变参，返回 *IntCmd（新建字段数）。
func (s *Session) HMSet(ctx context.Context, key string, pairs ...any) Ticket[int64] {
	if len(pairs) == 0 {
		return readyTicket[int64](0)
	}
	c := s.prepare(len(key)+len(pairs)*8).HSet(ctx, key, pairs...)
	return addTicket[int64](s, ctx, c)
}

// HIncrBy HINCRBY → 增后值（*IntCmd）。
func (s *Session) HIncrBy(ctx context.Context, key, field string, delta int64) Ticket[int64] {
	c := s.prepare(len(key)+len(field)+8).HIncrBy(ctx, key, field, delta)
	return addTicket[int64](s, ctx, c)
}

// HExists HEXISTS → 是否存在该 field（*BoolCmd）。
func (s *Session) HExists(ctx context.Context, key, field string) Ticket[bool] {
	c := s.prepare(len(key)+len(field)).HExists(ctx, key, field)
	return addTicket[bool](s, ctx, c)
}

// HKeys HKEYS → field 名切片（*StringSliceCmd）。
func (s *Session) HKeys(ctx context.Context, key string) Ticket[[]string] {
	c := s.prepare(len(key)).HKeys(ctx, key)
	return addTicket[[]string](s, ctx, c)
}

// HVals HVALS → value 切片（*StringSliceCmd）。
func (s *Session) HVals(ctx context.Context, key string) Ticket[[]string] {
	c := s.prepare(len(key)).HVals(ctx, key)
	return addTicket[[]string](s, ctx, c)
}

// HLen HLEN → field 数（*IntCmd）。
func (s *Session) HLen(ctx context.Context, key string) Ticket[int64] {
	c := s.prepare(len(key)).HLen(ctx, key)
	return addTicket[int64](s, ctx, c)
}

// HExpire HEXPIRE key <秒> FIELDS 1 <field>（对照 Rust h_expire，**秒**精度，需 Redis 7.4+）。
// go-redis v9 的 HExpire 有原生方法但签名随小版本变动较大；为稳妥用 Do 原始命令，返回 *Cmd。
// 返回单 field 状态码数组（1=设/2=已过期删/0=条件未满足/-2=无此 field）。入参 ttlSecs 为秒。
func (s *Session) HExpire(ctx context.Context, key string, ttlSecs int64, field string) Ticket[any] {
	c := s.prepare(len(key)+len(field)+8).Do(ctx, "HEXPIRE", key, ttlSecs, "FIELDS", 1, field)
	return addTicket[any](s, ctx, c)
}

// ═══════════════════════════ 补齐：string 扩展族 ═══════════════════════════
// 对照 Rust set_nx/set_ttl/get_set/append/str_len/incr_by_float/decr_by/incr。
// go-redis：SetNX → *BoolCmd；SetEx → *StatusCmd；GetSet → *StringCmd；Append/StrLen/Incr/Decr/DecrBy → *IntCmd；
// IncrByFloat → *FloatCmd。

// SetNX SETNX（不存在才设；带过期 expiration，0=不过期）→ 是否设置成功（*BoolCmd）。
// 对照 Rust set_nx。注意 go-redis 的 SetNX 第三参是过期 Duration（0 表永久）。
func (s *Session) SetNX(ctx context.Context, key string, val any) Ticket[bool] {
	c := s.prepare(len(key)+8).SetNX(ctx, key, val, 0)
	return addTicket[bool](s, ctx, c)
}

// SetEX SET key val EX <秒>（带秒级过期写）。对照 go-redis SetEx → *StatusCmd（返回 OK）。
// 注：与 SetTTL（毫秒 PX）区分——SetEX 是秒级，复刻 Java SETEX 语义。
func (s *Session) SetEX(ctx context.Context, key string, val any, ttlSecs int64) Ticket[string] {
	c := s.prepare(len(key)+8).SetEx(ctx, key, val, time.Duration(ttlSecs)*time.Second)
	return addTicket[string](s, ctx, c)
}

// PSetEX SET key val PX <毫秒>（带毫秒级过期写；等价 SetTTL，命名对齐 PSETEX 习惯）。*StatusCmd。
func (s *Session) PSetEX(ctx context.Context, key string, val any, ttlMillis int64) Ticket[string] {
	c := s.prepare(len(key)+8).Set(ctx, key, val, durationFromMillis(ttlMillis))
	return addTicket[string](s, ctx, c)
}

// GetSet GETSET → 旧值（key 不存在时 Result() 返回 redis.Nil）。*StringCmd。
func (s *Session) GetSet(ctx context.Context, key string, val any) Ticket[string] {
	c := s.prepare(len(key)+8).GetSet(ctx, key, val)
	return addTicket[string](s, ctx, c)
}

// Append APPEND → 追加后长度（*IntCmd）。
func (s *Session) Append(ctx context.Context, key, val string) Ticket[int64] {
	c := s.prepare(len(key)+len(val)).Append(ctx, key, val)
	return addTicket[int64](s, ctx, c)
}

// StrLen STRLEN → 值长度（*IntCmd）。
func (s *Session) StrLen(ctx context.Context, key string) Ticket[int64] {
	c := s.prepare(len(key)).StrLen(ctx, key)
	return addTicket[int64](s, ctx, c)
}

// IncrByFloat INCRBYFLOAT → 增后值（*FloatCmd）。
func (s *Session) IncrByFloat(ctx context.Context, key string, delta float64) Ticket[float64] {
	c := s.prepare(len(key)+8).IncrByFloat(ctx, key, delta)
	return addTicket[float64](s, ctx, c)
}

// Incr INCR → 自增 1 后的值（*IntCmd）。
func (s *Session) Incr(ctx context.Context, key string) Ticket[int64] {
	c := s.prepare(len(key)).Incr(ctx, key)
	return addTicket[int64](s, ctx, c)
}

// Decr DECR → 自减 1 后的值（*IntCmd）。
func (s *Session) Decr(ctx context.Context, key string) Ticket[int64] {
	c := s.prepare(len(key)).Decr(ctx, key)
	return addTicket[int64](s, ctx, c)
}

// DecrBy DECRBY → 减后值（*IntCmd）。对照 Rust decr_by。
func (s *Session) DecrBy(ctx context.Context, key string, delta int64) Ticket[int64] {
	c := s.prepare(len(key)+8).DecrBy(ctx, key, delta)
	return addTicket[int64](s, ctx, c)
}

// ═══════════════════════════ 补齐：stream 读/管理族 ═══════════════════════════
// 对照 Rust x_ack/x_del/x_len/x_range/x_rev_range/x_trim_minid + XREADGROUP/XGROUPCREATE。
// go-redis：XAck/XDel/XLen/XTrimMinID → *IntCmd；XRange/XRevRange → *XMessageSliceCmd；
// XReadGroup → *XStreamSliceCmd；XGroupCreate/XGroupCreateMkStream → *StatusCmd。

// XAck XACK → ack 数（*IntCmd）。空 ids 短路返回 0（对照 Rust x_ack 空短路）。
func (s *Session) XAck(ctx context.Context, stream, group string, ids ...string) Ticket[int64] {
	if len(ids) == 0 {
		return readyTicket[int64](0)
	}
	est := len(stream) + len(group)
	for _, id := range ids {
		est += len(id)
	}
	c := s.prepare(est).XAck(ctx, stream, group, ids...)
	return addTicket[int64](s, ctx, c)
}

// XDel XDEL → 删除数（*IntCmd）。空 ids 短路返回 0（对照 Rust x_del 空短路）。
func (s *Session) XDel(ctx context.Context, stream string, ids ...string) Ticket[int64] {
	if len(ids) == 0 {
		return readyTicket[int64](0)
	}
	est := len(stream)
	for _, id := range ids {
		est += len(id)
	}
	c := s.prepare(est).XDel(ctx, stream, ids...)
	return addTicket[int64](s, ctx, c)
}

// XLen XLEN → stream 长度（*IntCmd）。
func (s *Session) XLen(ctx context.Context, stream string) Ticket[int64] {
	c := s.prepare(len(stream)).XLen(ctx, stream)
	return addTicket[int64](s, ctx, c)
}

// XTrimMinID XTRIM MINID（**精确**，无 `~`）→ 删除数（*IntCmd）。
// 对照 Rust x_trim_minid（精确，审查 P1-1：勿误用 `~` 近似）。go-redis 的 XTrimMinID 即精确版。
func (s *Session) XTrimMinID(ctx context.Context, stream, minID string) Ticket[int64] {
	c := s.prepare(len(stream)+len(minID)).XTrimMinID(ctx, stream, minID)
	return addTicket[int64](s, ctx, c)
}

// XRange XRANGE key start end（"-"/"+" 表全范围）→ 消息切片（*XMessageSliceCmd）。
func (s *Session) XRange(ctx context.Context, stream, start, stop string) Ticket[[]redis.XMessage] {
	c := s.prepare(len(stream)+len(start)+len(stop)).XRange(ctx, stream, start, stop)
	return addTicket[[]redis.XMessage](s, ctx, c)
}

// XRevRange XREVRANGE key end start → 消息切片（*XMessageSliceCmd）。
func (s *Session) XRevRange(ctx context.Context, stream, stop, start string) Ticket[[]redis.XMessage] {
	c := s.prepare(len(stream)+len(start)+len(stop)).XRevRange(ctx, stream, stop, start)
	return addTicket[[]redis.XMessage](s, ctx, c)
}

// XReadGroup XREADGROUP（消费组读；⚠ 带 BLOCK 不应进 pipeline，由调用方保证不阻塞）。
// 对照 Rust（commands 层有，pipeline 层补此入口）。go-redis 用 *redis.XReadGroupArgs → *XStreamSliceCmd。
// streamsAndIDs 形如 ["streamA","streamB",">",">"]（前半 stream、后半各自起始 ID，与 go-redis 一致）。
func (s *Session) XReadGroup(ctx context.Context, group, consumer string, count int64, streamsAndIDs ...string) Ticket[[]redis.XStream] {

	est := len(group) + len(consumer)
	for _, x := range streamsAndIDs {
		est += len(x)
	}
	c := s.prepare(est).XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    group,
		Consumer: consumer,
		Streams:  streamsAndIDs,
		Count:    count,
	})
	return addTicket[[]redis.XStream](s, ctx, c)
}

// XGroupCreate XGROUP CREATE（start "0" 从头 / "$" 仅新消息；组已存在为命令级 BUSYGROUP error）。
// *StatusCmd。需 stream 已存在；要 stream 不存在时自动建用 XGroupCreateMkStream。
func (s *Session) XGroupCreate(ctx context.Context, stream, group, start string) Ticket[string] {
	c := s.prepare(len(stream)+len(group)+len(start)).XGroupCreate(ctx, stream, group, start)
	return addTicket[string](s, ctx, c)
}

// XGroupCreateMkStream XGROUP CREATE ... MKSTREAM（stream 不存在则创建）。*StatusCmd。
func (s *Session) XGroupCreateMkStream(ctx context.Context, stream, group, start string) Ticket[string] {
	c := s.prepare(len(stream)+len(group)+len(start)).XGroupCreateMkStream(ctx, stream, group, start)
	return addTicket[string](s, ctx, c)
}

// ═══════════════════════════ 补齐：script 族 ═══════════════════════════
// 对照 Rust script_load/eval_sha/script_exists。
// go-redis：ScriptLoad → *StringCmd（sha1）；EvalSha → *Cmd；ScriptExists → *BoolSliceCmd。

// ScriptLoad SCRIPT LOAD → sha1（*StringCmd）。⚠ cluster 下仅落单节点。
func (s *Session) ScriptLoad(ctx context.Context, script string) Ticket[string] {
	c := s.prepare(len(script)).ScriptLoad(ctx, script)
	return addTicket[string](s, ctx, c)
}

// EvalSha EVALSHA（NOSCRIPT 时调用方需先 ScriptLoad 或退回 Eval）。*Cmd → any。
func (s *Session) EvalSha(ctx context.Context, sha string, keys []string, args ...any) Ticket[any] {
	c := s.prepare(len(sha)+len(keys)*8).EvalSha(ctx, sha, keys, args...)
	return addTicket[any](s, ctx, c)
}

// ScriptExists SCRIPT EXISTS（多 sha）→ 各是否已缓存（*BoolSliceCmd）。
// 空 shas 短路返回空切片（对照 Rust script_exists 空短路）。
func (s *Session) ScriptExists(ctx context.Context, shas ...string) Ticket[[]bool] {
	if len(shas) == 0 {
		return readyTicket[[]bool](nil)
	}
	est := 0
	for _, sh := range shas {
		est += len(sh)
	}
	c := s.prepare(est).ScriptExists(ctx, shas...)
	return addTicket[[]bool](s, ctx, c)
}

// ═══════════════════════════ 补齐：RedisJSON 族 ═══════════════════════════
// 对照 Rust json_set/json_get/json_del/json_num_incr_by(i64)/json_num_incr_by_f64。
// miniredis 不支持 → 测试 env-gate。go-redis 无原生 JSON.* Pipeliner 方法，统一用 p.Do 原始命令，
// 返回 *Cmd（包成 Ticket[any]，调用方自行类型化）。

// JSONSet JSON.SET key path json（*Cmd，成功返回 "OK"）。
func (s *Session) JSONSet(ctx context.Context, key, path, jsonStr string) Ticket[any] {
	c := s.prepare(len(key)+len(path)+len(jsonStr)).Do(ctx, "JSON.SET", key, path, jsonStr)
	return addTicket[any](s, ctx, c)
}

// JSONGet JSON.GET key path（*Cmd，返回 JSON 字符串；不存在时 Result() 返回 redis.Nil）。
func (s *Session) JSONGet(ctx context.Context, key, path string) Ticket[any] {
	c := s.prepare(len(key)+len(path)).Do(ctx, "JSON.GET", key, path)
	return addTicket[any](s, ctx, c)
}

// JSONDel JSON.DEL key path → 删除的路径数（*Cmd → 整数）。
func (s *Session) JSONDel(ctx context.Context, key, path string) Ticket[any] {
	c := s.prepare(len(key)+len(path)).Do(ctx, "JSON.DEL", key, path)
	return addTicket[any](s, ctx, c)
}

// JSONNumIncrBy JSON.NUMINCRBY（**整数** delta）。对照 Rust json_num_incr_by(i64)：撮合数量是整数，
// 用 int64 避免把 5.0 原样下发让 RedisJSON 把整数字段写成浮点 shape。*Cmd。
func (s *Session) JSONNumIncrBy(ctx context.Context, key, path string, delta int64) Ticket[any] {
	c := s.prepare(len(key)+len(path)+8).Do(ctx, "JSON.NUMINCRBY", key, path, delta)
	return addTicket[any](s, ctx, c)
}

// JSONNumIncrByFloat JSON.NUMINCRBY（**浮点** delta）。对照 Rust json_num_incr_by_f64：仅当字段本身
// 就是浮点时用（会保留/制造 JSON 浮点形态）。*Cmd。
func (s *Session) JSONNumIncrByFloat(ctx context.Context, key, path string, delta float64) Ticket[any] {
	c := s.prepare(len(key)+len(path)+8).Do(ctx, "JSON.NUMINCRBY", key, path, delta)
	return addTicket[any](s, ctx, c)
}

// ═══════════════════════════ 补齐：RediSearch (FT) 族 ═══════════════════════════
// 对照 Rust ft_search/ft_aggregate。miniredis 不支持 → 测试 env-gate。
// go-redis 无原生 FT.* Pipeliner 方法，统一用 p.Do 原始命令，返回 *Cmd（原样透传，
// typed 解析归 search 模块）。

// FTSearch FT.SEARCH index query（*Cmd，原样透传搜索结果）。对照 Rust ft_search。
func (s *Session) FTSearch(ctx context.Context, index, query string) Ticket[any] {
	c := s.prepare(len(index)+len(query)).Do(ctx, "FT.SEARCH", index, query)
	return addTicket[any](s, ctx, c)
}

// FTAggregate FT.AGGREGATE index query（*Cmd）。对照 Rust ft_aggregate。
func (s *Session) FTAggregate(ctx context.Context, index, query string) Ticket[any] {
	c := s.prepare(len(index)+len(query)).Do(ctx, "FT.AGGREGATE", index, query)
	return addTicket[any](s, ctx, c)
}

// ═══════════════════════════ 补齐：business-stream（业务事件）族 ═══════════════════════════
// 对照 Rust publish_stream / publish_stream_default：把 data 包进与 partition 一致的
// Envelope{topic=stream, event, data}（标准 JSON，passthrough 省略），XADD stream * data <envelope>，
// 返回 entry ID。一个 pipeline 可连发多条 event。⚠ 与原生 Publish（Pub/Sub）区分。

// PublishStream 发布业务 Stream 事件（对照 Rust publish_stream）。data 任意可 JSON 序列化值。
// stream/event 为空 → 返回 ready 的 KindConfig 错（对照 Rust Config 错）。go-redis XAdd → *StringCmd（entry ID）。
func (s *Session) PublishStream(ctx context.Context, stream, event string, data any) Ticket[string] {

	if stream == "" || event == "" {
		// 复刻 Rust 的 InvalidPublish：不入队、不触网，Result() 直接给确定性错误。
		return errTicket[string](newErr(KindConfig, "InvalidPublish: stream/event 为空(stream=%q,event=%q)", stream, event))
	}
	dataRaw, err := json.Marshal(data)
	if err != nil {
		return errTicket[string](newErr(KindCodec, "publish_stream data 序列化失败: %v", err))
	}
	env := pipeEnvelope{Topic: stream, Event: event, Data: json.RawMessage(dataRaw)}
	body, err := json.Marshal(env)
	if err != nil {
		return errTicket[string](newErr(KindCodec, "publish_stream envelope 序列化失败: %v", err))
	}
	c := s.prepare(len(stream)+len(body)+len(pipeDataField)).XAdd(ctx, &redis.XAddArgs{
		Stream: stream,
		Values: map[string]interface{}{pipeDataField: body},
	})
	return addTicket[string](s, ctx, c)
}

// PublishStreamDefault publish_stream 用默认 event "msg"（对照 Rust publish_stream_default）。
func (s *Session) PublishStreamDefault(ctx context.Context, stream string, data any) Ticket[string] {
	return s.PublishStream(ctx, stream, "msg", data)
}

// ═══════════════════════════ 补齐(本轮)：key/string 余项 ═══════════════════════════
// 对照 Rust expire_at_secs/expire_at_millis/persist/exists/exists_multi/pttl/ttl/key_type/
// get_del/set_range/get_range/del_multi。
// go-redis：ExpireAt/PExpireAt/Persist → *BoolCmd；Exists → *IntCmd（变参 keys）；
// PTTL/TTL → *DurationCmd（这里为忠实复刻 Rust 返回的「原始 i64」语义，改走 p.Do 取裸整数：
// PTTL 返毫秒、TTL 返秒，-1=无 TTL、-2=key 不存在——若用 DurationCmd.Val() 会把 -1/-2 折成
// -1ns/-2ns 的 Duration，丢失语义，故取原始 int64）；Type → *StatusCmd→string；
// GetDel → *StringCmd；SetRange → *IntCmd；GetRange → *StringCmd；Del(多 key) → *IntCmd。

// ExpireAtSecs EXPIREAT（绝对过期，epoch **秒**）→ 是否设置成功（*BoolCmd）。对照 Rust expire_at_secs。
// go-redis 的 ExpireAt 接收 time.Time，这里把 unix 秒转回 time.Time 下发 EXPIREAT。
func (s *Session) ExpireAtSecs(ctx context.Context, key string, unixSecs int64) Ticket[bool] {
	c := s.prepare(len(key)+8).ExpireAt(ctx, key, time.Unix(unixSecs, 0))
	return addTicket[bool](s, ctx, c)
}

// ExpireAtMillis PEXPIREAT（绝对过期，epoch **毫秒**）→ 是否设置成功（*BoolCmd）。对照 Rust expire_at_millis。
// go-redis 的 PExpireAt 接收 time.Time（毫秒精度），由 unixMs 转换。
func (s *Session) ExpireAtMillis(ctx context.Context, key string, unixMs int64) Ticket[bool] {
	c := s.prepare(len(key)+8).PExpireAt(ctx, key, time.UnixMilli(unixMs))
	return addTicket[bool](s, ctx, c)
}

// Persist PERSIST（去掉 TTL）→ 是否真的去掉（*BoolCmd）。对照 Rust persist。
func (s *Session) Persist(ctx context.Context, key string) Ticket[bool] {
	c := s.prepare(len(key)).Persist(ctx, key)
	return addTicket[bool](s, ctx, c)
}

// Exists EXISTS（单 key）→ 是否存在（*IntCmd 0/1，这里转 bool）。对照 Rust exists（返 bool）。
func (s *Session) Exists(ctx context.Context, key string) Ticket[bool] {
	pipe := s.prepare(len(key))
	c := pipe.Exists(ctx, key)
	// EXISTS 返计数；单 key 时 0/1 → bool。
	return addTicket[bool](s, ctx, c)
}

// ExistsMulti EXISTS（多 key）→ 存在计数（*IntCmd；⚠ cluster 跨 slot → CROSSSLOT）。对照 Rust exists_multi。
// 空 keys 短路返回 0（对齐 Rust ready(Int(0))，不发非法空 EXISTS、不触网）。
func (s *Session) ExistsMulti(ctx context.Context, keys ...string) Ticket[int64] {
	if len(keys) == 0 {
		return readyTicket[int64](0)
	}
	est := 0
	for _, k := range keys {
		est += len(k)
	}
	c := s.prepare(est).Exists(ctx, keys...)
	return addTicket[int64](s, ctx, c)
}

// PTTL PTTL → 剩余毫秒（**原始 i64**：>=0 剩余 ms，-1 无 TTL，-2 不存在）。对照 Rust pttl（返裸 i64 ms）。
// 走 p.Do 取裸整数：避免 *DurationCmd.Val() 把 -1/-2 折成 -1ns/-2ns 丢失语义。
func (s *Session) PTTL(ctx context.Context, key string) Ticket[int64] {
	c := s.prepare(len(key)).Do(ctx, "PTTL", key)
	return addTicket[int64](s, ctx, c)
}

// TTL TTL → 剩余秒（**原始 i64**：>=0 剩余秒，-1 无 TTL，-2 不存在）。对照 Rust ttl（返裸 i64 秒）。
func (s *Session) TTL(ctx context.Context, key string) Ticket[int64] {
	c := s.prepare(len(key)).Do(ctx, "TTL", key)
	return addTicket[int64](s, ctx, c)
}

// KeyType TYPE → 类型名（"string"/"list"/"hash"/"set"/"zset"/"stream"/"none"）。*StatusCmd→string。对照 Rust key_type。
func (s *Session) KeyType(ctx context.Context, key string) Ticket[string] {
	c := s.prepare(len(key)).Type(ctx, key)
	return addTicket[string](s, ctx, c)
}

// GetDel GETDEL → 取并删旧值（key 不存在时 Result() 返回 redis.Nil）。*StringCmd。对照 Rust get_del。
func (s *Session) GetDel(ctx context.Context, key string) Ticket[string] {
	c := s.prepare(len(key)).GetDel(ctx, key)
	return addTicket[string](s, ctx, c)
}

// SetRange SETRANGE key offset val → 修改后字符串长度（*IntCmd）。对照 Rust set_range。
func (s *Session) SetRange(ctx context.Context, key string, offset int64, val string) Ticket[int64] {
	c := s.prepare(len(key)+len(val)+8).SetRange(ctx, key, offset, val)
	return addTicket[int64](s, ctx, c)
}

// GetRange GETRANGE key start end → 子串（*StringCmd）。对照 Rust get_range。
func (s *Session) GetRange(ctx context.Context, key string, start, end int64) Ticket[string] {
	c := s.prepare(len(key)+16).GetRange(ctx, key, start, end)
	return addTicket[string](s, ctx, c)
}

// DelMulti DEL（多 key）→ 删除数（*IntCmd；⚠ cluster 跨 slot → CROSSSLOT）。对照 Rust del_multi。
// 空 keys 短路返回 0（对齐 Rust ready(Int(0))，不发非法空 DEL）。
func (s *Session) DelMulti(ctx context.Context, keys ...string) Ticket[int64] {
	if len(keys) == 0 {
		return readyTicket[int64](0)
	}
	est := 0
	for _, k := range keys {
		est += len(k)
	}
	c := s.prepare(est).Del(ctx, keys...)
	return addTicket[int64](s, ctx, c)
}

// Keys KEYS pattern → 匹配 key 切片（*StringSliceCmd）。对照 Rust keys。
// ⚠ 全量扫描 + cluster 仅落单节点，生产慎用（同 Rust 注释）。
func (s *Session) Keys(ctx context.Context, pattern string) Ticket[[]string] {
	c := s.prepare(len(pattern)).Keys(ctx, pattern)
	return addTicket[[]string](s, ctx, c)
}

// Dump DUMP key → 序列化值（key 不存在时 Result() 返回 redis.Nil）。*StringCmd（二进制串）。对照 Rust dump。
func (s *Session) Dump(ctx context.Context, key string) Ticket[string] {
	c := s.prepare(len(key)).Dump(ctx, key)
	return addTicket[string](s, ctx, c)
}

// ═══════════════════════════ 补齐(本轮)：hash 余项 ═══════════════════════════
// 对照 Rust h_set_nx/h_rand_field(+count)/h_incr_by_float/h_decr_by/h_decr_by_and_del(_one)。
// go-redis：HSetNX → *BoolCmd；HRandField → *StringSliceCmd；HIncrByFloat → *FloatCmd；
// HIncrBy(负 delta) → *IntCmd；hDecrByAndDel 走 EVAL → *Cmd→int64。

// HSetNX HSETNX（field 不存在才设）→ 是否新建（*BoolCmd）。对照 Rust h_set_nx。
func (s *Session) HSetNX(ctx context.Context, key, field string, val any) Ticket[bool] {
	c := s.prepare(len(key)+len(field)+8).HSetNX(ctx, key, field, val)
	return addTicket[bool](s, ctx, c)
}

// HRandField HRANDFIELD key count → 随机 field 列表（count<0 允许重复）。*StringSliceCmd。
// 对照 Rust h_rand_field(单个,count=1)/h_rand_field_count；这里 count 形态统一为带 count。
func (s *Session) HRandField(ctx context.Context, key string, count int) Ticket[[]string] {
	c := s.prepare(len(key)+8).HRandField(ctx, key, count)
	return addTicket[[]string](s, ctx, c)
}

// HIncrByFloat HINCRBYFLOAT → 增后值（*FloatCmd）。对照 Rust h_incr_by_float。
func (s *Session) HIncrByFloat(ctx context.Context, key, field string, delta float64) Ticket[float64] {
	c := s.prepare(len(key)+len(field)+8).HIncrByFloat(ctx, key, field, delta)
	return addTicket[float64](s, ctx, c)
}

// HDecrBy HINCRBY 负增（对照 Rust h_decr_by = HINCRBY key field -delta）→ 减后值（*IntCmd）。
func (s *Session) HDecrBy(ctx context.Context, key, field string, delta int64) Ticket[int64] {
	c := s.prepare(len(key)+len(field)+8).HIncrBy(ctx, key, field, -delta)
	return addTicket[int64](s, ctx, c)
}

// hDecrByAndDelLua —— **逐字节照搬** Rust H_DECR_BY_AND_DEL_LUA（pipeline.rs:36，本身逐字复刻 Java
// /lua/hash_hdecriby_del.lua）：HINCRBY 负 delta 自减，余值 <= 0 则 HDEL 该 field，返回自减后余值。
// Rust 用 "...\n\" 续行拼出该文本；这里用 Go 反引号原始字符串保持**完全相同**的换行与空格（含 if
// 体的 4 空格缩进、各行末尾分号、Lua 单引号），保证撮合热路径在两端字节一致。
// KEYS=[key] ARGV=[field, delta]，cluster 安全（key 经 KEYS 路由）。
const hDecrByAndDelLua = `local k = KEYS[1];
local hk = ARGV[1];
local delta = tonumber(ARGV[2]) or 1;
local v = redis.call('hincrby', k, hk, -delta);
if v <= 0 then
    redis.call('hdel', k, hk);
end
return v;`

// HDecrByAndDel hash field 自减 delta，**余值 <= 0 则删该 field**，返回自减后余值（撮合热路径）。
// 对照 Rust h_decr_by_and_del：EVAL hDecrByAndDelLua KEYS=[key] ARGV=[field, delta]。
// go-redis Eval → *Cmd，extract 取 int64（Lua 的 hincrby 返回整数）。
func (s *Session) HDecrByAndDel(ctx context.Context, key, field string, delta int64) Ticket[int64] {
	c := s.prepare(len(key)+len(field)+len(hDecrByAndDelLua)+8).Eval(ctx, hDecrByAndDelLua, []string{key}, field, delta)
	return addTicket[int64](s, ctx, c)
}

// HDecrByAndDelOne HDecrByAndDel 的 delta=1（对照 Rust h_decr_by_and_del_one）。
func (s *Session) HDecrByAndDelOne(ctx context.Context, key, field string) Ticket[int64] {
	return s.HDecrByAndDel(ctx, key, field, 1)
}

// ═══════════════════════════ 补齐(本轮)：list 余项 ═══════════════════════════
// 对照 Rust l_push_if_absent(LPUSHX)/r_push_if_absent(RPUSHX)/l_pos(LPOS)/l_insert_before/
// l_insert_after/l_pop_count/r_pop_count。
// go-redis：LPushX/RPushX/LInsert/LPos → *IntCmd；LPopCount/RPopCount → *StringSliceCmd。

// LPushX LPUSHX（仅 key 存在才 push；对照 Rust l_push_if_absent）→ push 后长度（*IntCmd，key 不存在返 0）。
func (s *Session) LPushX(ctx context.Context, key string, val any) Ticket[int64] {
	c := s.prepare(len(key)+8).LPushX(ctx, key, val)
	return addTicket[int64](s, ctx, c)
}

// RPushX RPUSHX（对照 Rust r_push_if_absent）→ push 后长度（*IntCmd）。
func (s *Session) RPushX(ctx context.Context, key string, val any) Ticket[int64] {
	c := s.prepare(len(key)+8).RPushX(ctx, key, val)
	return addTicket[int64](s, ctx, c)
}

// LPos LPOS（首个匹配下标；不存在时 Result() 返回 redis.Nil）。*IntCmd。对照 Rust l_pos。
func (s *Session) LPos(ctx context.Context, key, val string) Ticket[int64] {

	c := s.prepare(len(key)+len(val)).LPos(ctx, key, val, redis.LPosArgs{})
	return addTicket[int64](s, ctx, c)
}

// LInsertBefore LINSERT BEFORE pivot val → 插入后长度（-1=pivot 不存在）。*IntCmd。对照 Rust l_insert_before。
func (s *Session) LInsertBefore(ctx context.Context, key string, pivot, val any) Ticket[int64] {
	c := s.prepare(len(key)+16).LInsertBefore(ctx, key, pivot, val)
	return addTicket[int64](s, ctx, c)
}

// LInsertAfter LINSERT AFTER pivot val → 插入后长度。*IntCmd。对照 Rust l_insert_after。
func (s *Session) LInsertAfter(ctx context.Context, key string, pivot, val any) Ticket[int64] {
	c := s.prepare(len(key)+16).LInsertAfter(ctx, key, pivot, val)
	return addTicket[int64](s, ctx, c)
}

// LPopCount LPOP key count → 弹出的多个元素（*StringSliceCmd）。对照 Rust l_pop_count。
func (s *Session) LPopCount(ctx context.Context, key string, count int) Ticket[[]string] {
	c := s.prepare(len(key)+8).LPopCount(ctx, key, count)
	return addTicket[[]string](s, ctx, c)
}

// RPopCount RPOP key count → 弹出的多个元素（*StringSliceCmd）。对照 Rust r_pop_count。
func (s *Session) RPopCount(ctx context.Context, key string, count int) Ticket[[]string] {
	c := s.prepare(len(key)+8).RPopCount(ctx, key, count)
	return addTicket[[]string](s, ctx, c)
}

// ═══════════════════════════ 补齐(本轮)：set 余项 ═══════════════════════════
// 对照 Rust s_move/s_mis_member/s_rand_member(+count)/s_diff/s_inter/s_union/s_pop_count。
// go-redis：SMove → *BoolCmd；SMIsMember → *BoolSliceCmd；SRandMember → *StringCmd；
// SRandMemberN/SPopN/SDiff/SInter/SUnion → *StringSliceCmd。

// SMove SMOVE src dst member（⚠ src/dst 须同 slot）→ 是否移动（*BoolCmd）。对照 Rust s_move。
func (s *Session) SMove(ctx context.Context, src, dst string, member any) Ticket[bool] {
	c := s.prepare(len(src)+len(dst)+8).SMove(ctx, src, dst, member)
	return addTicket[bool](s, ctx, c)
}

// SMIsMember SMISMEMBER（多 member）→ 各是否成员（[]bool，顺序对应入参）。*BoolSliceCmd。对照 Rust s_mis_member。
// 空 members 短路返回空切片（对齐 Rust ready(Array([]))，不发非法空 SMISMEMBER）。
func (s *Session) SMIsMember(ctx context.Context, key string, members ...any) Ticket[[]bool] {
	if len(members) == 0 {
		return readyTicket[[]bool](nil)
	}
	c := s.prepare(len(key)+len(members)*8).SMIsMember(ctx, key, members...)
	return addTicket[[]bool](s, ctx, c)
}

// SRandMember SRANDMEMBER key count（count<0 允许重复）→ 随机 member 列表（*StringSliceCmd）。
// 对照 Rust s_rand_member(单个)/s_rand_member_count；统一为带 count 形态。
func (s *Session) SRandMember(ctx context.Context, key string, count int64) Ticket[[]string] {
	c := s.prepare(len(key)+8).SRandMemberN(ctx, key, count)
	return addTicket[[]string](s, ctx, c)
}

// SDiff SDIFF（多 key 差集，⚠ 同 slot）→ member 切片（*StringSliceCmd）。对照 Rust s_diff。空 keys 短路。
func (s *Session) SDiff(ctx context.Context, keys ...string) Ticket[[]string] {
	if len(keys) == 0 {
		return readyTicket[[]string](nil)
	}
	est := 0
	for _, k := range keys {
		est += len(k)
	}
	c := s.prepare(est).SDiff(ctx, keys...)
	return addTicket[[]string](s, ctx, c)
}

// SInter SINTER（多 key 交集，⚠ 同 slot）→ member 切片。对照 Rust s_inter。空 keys 短路。
func (s *Session) SInter(ctx context.Context, keys ...string) Ticket[[]string] {
	if len(keys) == 0 {
		return readyTicket[[]string](nil)
	}
	est := 0
	for _, k := range keys {
		est += len(k)
	}
	c := s.prepare(est).SInter(ctx, keys...)
	return addTicket[[]string](s, ctx, c)
}

// SUnion SUNION（多 key 并集，⚠ 同 slot）→ member 切片。对照 Rust s_union。空 keys 短路。
func (s *Session) SUnion(ctx context.Context, keys ...string) Ticket[[]string] {
	if len(keys) == 0 {
		return readyTicket[[]string](nil)
	}
	est := 0
	for _, k := range keys {
		est += len(k)
	}
	c := s.prepare(est).SUnion(ctx, keys...)
	return addTicket[[]string](s, ctx, c)
}

// SPopCount SPOP key count → 弹出的多个 member（*StringSliceCmd）。对照 Rust s_pop_count。
func (s *Session) SPopCount(ctx context.Context, key string, count int64) Ticket[[]string] {
	c := s.prepare(len(key)+8).SPopN(ctx, key, count)
	return addTicket[[]string](s, ctx, c)
}

// ═══════════════════════════ 补齐(本轮)：zset 余项 ═══════════════════════════
// 对照 Rust z_rank/z_rev_rank/z_count/z_m_score/z_pop_min(+count)/z_pop_max/z_rand_member(+count)/
// z_range_by_lex/z_lex_count/z_rem_range_by_lex/z_range(按下标)/z_rev_range/各 WithScores。
// go-redis：ZRank/ZRevRank/ZCount/ZLexCount/ZRemRangeByLex → *IntCmd；ZMScore → *FloatSliceCmd；
// ZPopMin/ZPopMax/各 WithScores → *ZSliceCmd→[]redis.Z；ZRange/ZRevRange/ZRangeByLex/ZRevRangeByLex/
// ZRandMember → *StringSliceCmd。
// 说明：ZCount 的 min/max 用字符串（支持 "(" 开区间 / "-inf"/"+inf"），与 Rust f64 形态都能表达，
// 这里取字符串以覆盖开闭区间（Rust z_count 用 f64 仅闭区间，Go 更通用且向下兼容）。

// ZRank ZRANK → member 排名（升序，0 起；不存在时 Result() 返回 redis.Nil）。*IntCmd。对照 Rust z_rank。
// 注：用基础 ZRANK（不带 WITHSCORE），兼容 redis 6.2- 与新版。
func (s *Session) ZRank(ctx context.Context, key, member string) Ticket[int64] {
	c := s.prepare(len(key)+len(member)).ZRank(ctx, key, member)
	return addTicket[int64](s, ctx, c)
}

// ZRevRank ZREVRANK → member 降序排名（0 起）。*IntCmd。对照 Rust z_rev_rank。
func (s *Session) ZRevRank(ctx context.Context, key, member string) Ticket[int64] {
	c := s.prepare(len(key)+len(member)).ZRevRank(ctx, key, member)
	return addTicket[int64](s, ctx, c)
}

// ZCount ZCOUNT key min max → 分数区间内成员数（*IntCmd）。min/max 字符串语法（"(" 开区间/"-inf"/"+inf"）。
// 对照 Rust z_count。
func (s *Session) ZCount(ctx context.Context, key, min, max string) Ticket[int64] {
	c := s.prepare(len(key)+len(min)+len(max)).ZCount(ctx, key, min, max)
	return addTicket[int64](s, ctx, c)
}

// ZMScore ZMSCORE（多 member）→ 各分数（[]float64，缺失成员为 0；顺序对应入参）。*FloatSliceCmd。
// 对照 Rust z_m_score。空 members 短路返回空切片。
func (s *Session) ZMScore(ctx context.Context, key string, members ...string) Ticket[[]float64] {
	if len(members) == 0 {
		return readyTicket[[]float64](nil)
	}
	est := len(key)
	for _, m := range members {
		est += len(m)
	}
	c := s.prepare(est).ZMScore(ctx, key, members...)
	return addTicket[[]float64](s, ctx, c)
}

// ZPopMin ZPOPMIN key count → 最小的 count 个 (member, score)（*ZSliceCmd → []redis.Z）。对照 Rust z_pop_min。
func (s *Session) ZPopMin(ctx context.Context, key string, count int64) Ticket[[]redis.Z] {
	c := s.prepare(len(key)+8).ZPopMin(ctx, key, count)
	return addTicket[[]redis.Z](s, ctx, c)
}

// ZPopMax ZPOPMAX key count → 最大的 count 个 (member, score)（*ZSliceCmd）。对照 Rust z_pop_max。
func (s *Session) ZPopMax(ctx context.Context, key string, count int64) Ticket[[]redis.Z] {
	c := s.prepare(len(key)+8).ZPopMax(ctx, key, count)
	return addTicket[[]redis.Z](s, ctx, c)
}

// ZRandMember ZRANDMEMBER key count（count<0 允许重复）→ 随机 member 列表（*StringSliceCmd）。
// 对照 Rust z_rand_member(单个)/z_rand_member_count；统一为带 count。
func (s *Session) ZRandMember(ctx context.Context, key string, count int) Ticket[[]string] {
	c := s.prepare(len(key)+8).ZRandMember(ctx, key, count)
	return addTicket[[]string](s, ctx, c)
}

// ZRangeByLex ZRANGEBYLEX key min max（min/max 用 "["/"("/"-"/"+" lex 语法）→ member 切片。*StringSliceCmd。
// 对照 Rust z_range_by_lex。go-redis 用 *redis.ZRangeBy{Min,Max}。
func (s *Session) ZRangeByLex(ctx context.Context, key, min, max string) Ticket[[]string] {

	c := s.prepare(len(key)+len(min)+len(max)).ZRangeByLex(ctx, key, &redis.ZRangeBy{Min: min, Max: max})
	return addTicket[[]string](s, ctx, c)
}

// ZRevRangeByLex ZREVRANGEBYLEX key max min → member 切片（*StringSliceCmd）。
// Rust 仅有 z_range_by_lex；这里补反向（go-redis 的 ZRangeBy 仍用 {Min,Max} 字段，内部按 REV 排列）。
func (s *Session) ZRevRangeByLex(ctx context.Context, key, max, min string) Ticket[[]string] {

	c := s.prepare(len(key)+len(min)+len(max)).ZRevRangeByLex(ctx, key, &redis.ZRangeBy{Min: min, Max: max})
	return addTicket[[]string](s, ctx, c)
}

// ZLexCount ZLEXCOUNT key min max → lex 区间内成员数（*IntCmd）。对照 Rust z_lex_count。
func (s *Session) ZLexCount(ctx context.Context, key, min, max string) Ticket[int64] {
	c := s.prepare(len(key)+len(min)+len(max)).ZLexCount(ctx, key, min, max)
	return addTicket[int64](s, ctx, c)
}

// ZRemRangeByLex ZREMRANGEBYLEX key min max → 删除数（*IntCmd）。对照 Rust z_rem_range_by_lex。
func (s *Session) ZRemRangeByLex(ctx context.Context, key, min, max string) Ticket[int64] {
	c := s.prepare(len(key)+len(min)+len(max)).ZRemRangeByLex(ctx, key, min, max)
	return addTicket[int64](s, ctx, c)
}

// ZRevRangeByRank ZREVRANGE（按 rank/下标，降序）→ member 切片（*StringSliceCmd）。对照 Rust z_rev_range。
// （已有 ZRangeByRank 对应 Rust z_range；此处补反向。）
func (s *Session) ZRevRangeByRank(ctx context.Context, key string, start, stop int64) Ticket[[]string] {
	c := s.prepare(len(key)+16).ZRevRange(ctx, key, start, stop)
	return addTicket[[]string](s, ctx, c)
}

// ZRangeWithScores ZRANGE ... WITHSCORES（按下标）→ []redis.Z（member+score）。*ZSliceCmd。对照 Rust z_range_with_scores。
func (s *Session) ZRangeWithScores(ctx context.Context, key string, start, stop int64) Ticket[[]redis.Z] {
	c := s.prepare(len(key)+16).ZRangeWithScores(ctx, key, start, stop)
	return addTicket[[]redis.Z](s, ctx, c)
}

// ZRevRangeWithScores ZREVRANGE ... WITHSCORES → []redis.Z。*ZSliceCmd。对照 Rust z_rev_range_with_scores。
func (s *Session) ZRevRangeWithScores(ctx context.Context, key string, start, stop int64) Ticket[[]redis.Z] {
	c := s.prepare(len(key)+16).ZRevRangeWithScores(ctx, key, start, stop)
	return addTicket[[]redis.Z](s, ctx, c)
}

// ZRangeByScoreWithScores ZRANGEBYSCORE ... WITHSCORES（min/max 字符串语法）→ []redis.Z。*ZSliceCmd。
// 对照 Rust z_range_by_score_with_scores。
func (s *Session) ZRangeByScoreWithScores(ctx context.Context, key, min, max string) Ticket[[]redis.Z] {

	c := s.prepare(len(key)+len(min)+len(max)).ZRangeByScoreWithScores(ctx, key, &redis.ZRangeBy{Min: min, Max: max})
	return addTicket[[]redis.Z](s, ctx, c)
}

// ZRevRangeByScoreWithScores ZREVRANGEBYSCORE ... WITHSCORES（注意 max 在前）→ []redis.Z。*ZSliceCmd。
// 对照 Rust z_rev_range_by_score_with_scores。
func (s *Session) ZRevRangeByScoreWithScores(ctx context.Context, key, max, min string) Ticket[[]redis.Z] {

	c := s.prepare(len(key)+len(min)+len(max)).ZRevRangeByScoreWithScores(ctx, key, &redis.ZRangeBy{Min: min, Max: max})
	return addTicket[[]redis.Z](s, ctx, c)
}

// ── zset LIMIT 分页重载（对照 Rust z_range_by_score_limit/z_rev_range_by_score_limit/z_range_by_lex_limit）──
// go-redis 的 ZRangeBy 结构体带 Offset/Count 字段，设置后即下发 LIMIT offset count。*StringSliceCmd。

// ZRangeByScoreLimit ZRANGEBYSCORE key min max LIMIT offset count。对照 Rust z_range_by_score_limit。
func (s *Session) ZRangeByScoreLimit(ctx context.Context, key, min, max string, offset, count int64) Ticket[[]string] {

	c := s.prepare(len(key)+len(min)+len(max)+16).ZRangeByScore(ctx, key, &redis.ZRangeBy{Min: min, Max: max, Offset: offset, Count: count})
	return addTicket[[]string](s, ctx, c)
}

// ZRevRangeByScoreLimit ZREVRANGEBYSCORE key max min LIMIT offset count。对照 Rust z_rev_range_by_score_limit。
func (s *Session) ZRevRangeByScoreLimit(ctx context.Context, key, max, min string, offset, count int64) Ticket[[]string] {

	c := s.prepare(len(key)+len(min)+len(max)+16).ZRevRangeByScore(ctx, key, &redis.ZRangeBy{Min: min, Max: max, Offset: offset, Count: count})
	return addTicket[[]string](s, ctx, c)
}

// ZRangeByLexLimit ZRANGEBYLEX key min max LIMIT offset count。对照 Rust z_range_by_lex_limit。
func (s *Session) ZRangeByLexLimit(ctx context.Context, key, min, max string, offset, count int64) Ticket[[]string] {

	c := s.prepare(len(key)+len(min)+len(max)+16).ZRangeByLex(ctx, key, &redis.ZRangeBy{Min: min, Max: max, Offset: offset, Count: count})
	return addTicket[[]string](s, ctx, c)
}

// ═══════════════════════════ 补齐(本轮)：stream 余项 ═══════════════════════════
// 对照 Rust x_trim_minid_approx(近似 `~`)/x_range_count(XRANGE COUNT)/x_rev_range_count。
// go-redis：XTrimMinIDApprox → *IntCmd；XRangeN/XRevRangeN → *XMessageSliceCmd。

// XTrimMinIDApprox XTRIM MINID ~ <minID>（**近似**，吞吐优先）→ 删除数（*IntCmd）。
// 对照 Rust x_trim_minid_approx；需要精确边界用已有 XTrimMinID。go-redis 的 XTrimMinIDApprox 下发 `~`。
func (s *Session) XTrimMinIDApprox(ctx context.Context, stream, minID string) Ticket[int64] {
	c := s.prepare(len(stream)+len(minID)).XTrimMinIDApprox(ctx, stream, minID, 0)
	return addTicket[int64](s, ctx, c)
}

// XRangeN XRANGE key start end COUNT n → 至多 n 条消息（*XMessageSliceCmd）。对照 Rust x_range_count。
func (s *Session) XRangeN(ctx context.Context, stream, start, stop string, count int64) Ticket[[]redis.XMessage] {
	c := s.prepare(len(stream)+len(start)+len(stop)+8).XRangeN(ctx, stream, start, stop, count)
	return addTicket[[]redis.XMessage](s, ctx, c)
}

// XRevRangeN XREVRANGE key end start COUNT n → 至多 n 条消息（*XMessageSliceCmd）。对照 Rust x_rev_range_count。
func (s *Session) XRevRangeN(ctx context.Context, stream, stop, start string, count int64) Ticket[[]redis.XMessage] {
	c := s.prepare(len(stream)+len(start)+len(stop)+8).XRevRangeN(ctx, stream, stop, start, count)
	return addTicket[[]redis.XMessage](s, ctx, c)
}

// ═══════════════════════════ 补齐(本轮)：script 余项 ═══════════════════════════
// 对照 Rust script_flush/script_kill。go-redis：ScriptFlush/ScriptKill → *StatusCmd（返回 OK）。
// ⚠ cluster 下仅落单节点（非全节点），需全节点请 per-node 各发。

// ScriptFlush SCRIPT FLUSH → 清空脚本缓存（*StatusCmd）。对照 Rust script_flush。
func (s *Session) ScriptFlush(ctx context.Context) Ticket[string] {
	c := s.prepare(16).ScriptFlush(ctx)
	return addTicket[string](s, ctx, c)
}

// ScriptKill SCRIPT KILL → 杀死正在运行的脚本（*StatusCmd；无脚本运行时为命令级 NOTBUSY error）。对照 Rust script_kill。
func (s *Session) ScriptKill(ctx context.Context) Ticket[string] {
	c := s.prepare(16).ScriptKill(ctx)
	return addTicket[string](s, ctx, c)
}

// ═══════════════════════════ 补齐(本轮)：RediSearch (FT) 余项 ═══════════════════════════
// 对照 Rust ft_drop_index/ft_drop_index_dd/ft_info。miniredis 不支持 → 测试 env-gate。
// go-redis 无原生 FT.* Pipeliner 方法，统一用 p.Do 原始命令 → *Cmd（Ticket[any]，typed 解析归 search 模块）。

// FTDropIndex FT.DROPINDEX index [DD]（dd=true 连同删除文档）→ *Cmd（成功返回 "OK"）。
// 对照 Rust ft_drop_index(dd=false)/ft_drop_index_dd(dd 可选)，这里 dd 作参数合二为一。
func (s *Session) FTDropIndex(ctx context.Context, index string, dd bool) Ticket[any] {
	pipe := s.prepare(len(index) + 8)
	var c *redis.Cmd
	if dd {
		c = pipe.Do(ctx, "FT.DROPINDEX", index, "DD")
	} else {
		c = pipe.Do(ctx, "FT.DROPINDEX", index)
	}
	return addTicket[any](s, ctx, c)
}

// FTInfo FT.INFO index → *Cmd（索引元信息，原样透传）。对照 Rust ft_info。
func (s *Session) FTInfo(ctx context.Context, index string) Ticket[any] {
	c := s.prepare(len(index)).Do(ctx, "FT.INFO", index)
	return addTicket[any](s, ctx, c)
}

// FTSearchArgs FT.SEARCH index 后接**原样 args**（SORTBY/LIMIT/DIALECT/RETURN/FILTER… 由调用方逐段给）。
// 对照 Rust ft_search_args。typed 结果解析建议走 search 模块；本入口只透传 → *Cmd。
func (s *Session) FTSearchArgs(ctx context.Context, index string, args ...string) Ticket[any] {
	full := make([]any, 0, len(args)+2)
	full = append(full, "FT.SEARCH", index)
	est := len(index)
	for _, a := range args {
		full = append(full, a)
		est += len(a)
	}
	c := s.prepare(est).Do(ctx, full...)
	return addTicket[any](s, ctx, c)
}

// FTAggregateArgs FT.AGGREGATE index 后接原样 args。对照 Rust ft_aggregate_args。*Cmd。
func (s *Session) FTAggregateArgs(ctx context.Context, index string, args ...string) Ticket[any] {
	full := make([]any, 0, len(args)+2)
	full = append(full, "FT.AGGREGATE", index)
	est := len(index)
	for _, a := range args {
		full = append(full, a)
		est += len(a)
	}
	c := s.prepare(est).Do(ctx, full...)
	return addTicket[any](s, ctx, c)
}

// FTCreateArgs FT.CREATE index 后接原样 args（schema / ON HASH|JSON / PREFIX… 由调用方给）。
// 对照 Rust ft_create_args。*Cmd（成功返回 "OK"）。
func (s *Session) FTCreateArgs(ctx context.Context, index string, args ...string) Ticket[any] {
	full := make([]any, 0, len(args)+2)
	full = append(full, "FT.CREATE", index)
	est := len(index)
	for _, a := range args {
		full = append(full, a)
		est += len(a)
	}
	c := s.prepare(est).Do(ctx, full...)
	return addTicket[any](s, ctx, c)
}

// ═══════════════════════════ 补齐：通用逃生舱 ═══════════════════════════
// 对照 Rust enqueue<T>(redis::Cmd)：任意命令的 raw 入口。go-redis 用 p.Do(ctx, args...) → *Cmd。

// Do 入队任意 raw 命令（typed 逃生舱，对照 Rust enqueue）。args 为完整命令 token
// （如 "SET","k","v"）。返回 Ticket[any]，调用方自行从结果类型化。
// ⚠ cluster 分桶按 args[1] 算 slot，非 EVAL 系且 key 不在 args[1] 的罕见命令可能误桶（同 Rust 提醒）。
func (s *Session) Do(ctx context.Context, args ...any) Ticket[any] {
	est := 0
	for _, a := range args {
		if str, ok := a.(string); ok {
			est += len(str)
		} else {
			est += 8
		}
	}
	c := s.prepare(est).Do(ctx, args...)
	return addTicket[any](s, ctx, c)
}

// Enqueue 是 Do 的别名（命名对齐 Rust enqueue）。
func (s *Session) Enqueue(ctx context.Context, args ...any) Ticket[any] {
	return s.Do(ctx, args...)
}

// errTicket 构造一个**确定性错误**的预置 ticket：不入队、不触网，Result() 立即返回 err。
// 用于 PublishStream 等入队前就已知失败（参数非法 / 序列化失败）的场景——对照 Rust 直接 Err 返回。
// 借用 stReady 状态机但 extract 返回 err（通过把 cmder 留 nil + 在 Result 走 stFlushed 分支不可行，
// 故单设状态：复用 stReady 的"不触网"语义，但用独立字段承载 error）。
func errTicket[T any](err error) Ticket[T] {
	st := stReady
	var zero T
	return Ticket[T]{state: &st, ready: zero, readyErr: err}
}

// ─────────────────────── 业务 Stream 事件信封常量 ───────────────────────
// 与 partition 包的 dataField / Envelope 保持一致（对照 Rust crate::partition::DATA_FIELD
// 与 crate::partition::Envelope）。partition 包的 dataField 是 **包内未导出常量**，pipeline.go
// 在 nedis 包不能直接引用，故在此定义同名同值常量（"data"）。Envelope 的 JSON 形态也与
// napart.Envelope 逐字段一致（topic/event/data/passthrough，标准 JSON，passthrough 省略）。
const pipeDataField = "data"

// pipeEnvelope 业务 Stream 事件信封（对照 Rust partition::Envelope / napart.Envelope）。
// passthrough 恒为 nil（[[feedback_rust_no_passthrough_implicit]] 不做隐式 MDC 透传，需透传请
// 显式放进 data），故 omitempty 下序列化时省略。
type pipeEnvelope struct {
	Topic       string `json:"topic"`
	Event       string `json:"event"`
	Data        any    `json:"data,omitempty"`
	Passthrough any    `json:"passthrough,omitempty"`
}

// durationFromMillis 把毫秒数转成 time.Duration（go-redis 过期接口要 Duration）。
// 非零下界由调用方语义保证；这里直接 ms→ns。
func durationFromMillis(ms int64) time.Duration {
	return time.Duration(ms) * time.Millisecond
}

// extractResult 从 go-redis Cmder 中零分配提取强类型结果。
func extractResult[T any](cmder redis.Cmder) (T, error) {
	var zero T
	if cmder == nil {
		return zero, nil
	}

	switch ptr := any(&zero).(type) {
	case *string:
		switch cmd := cmder.(type) {
		case *redis.StringCmd:
			v, err := cmd.Result()
			*ptr = v
			return zero, err
		case *redis.StatusCmd:
			v, err := cmd.Result()
			*ptr = v
			return zero, err
		case *redis.Cmd:
			v, err := cmd.Text()
			*ptr = v
			return zero, err
		}
	case *int64:
		switch cmd := cmder.(type) {
		case *redis.IntCmd:
			v, err := cmd.Result()
			*ptr = v
			return zero, err
		case *redis.Cmd:
			v, err := cmd.Int64()
			*ptr = v
			return zero, err
		}
	case *bool:
		switch cmd := cmder.(type) {
		case *redis.BoolCmd:
			v, err := cmd.Result()
			*ptr = v
			return zero, err
		case *redis.IntCmd:
			v, err := cmd.Result()
			*ptr = (v > 0)
			return zero, err
		case *redis.Cmd:
			v, err := cmd.Bool()
			*ptr = v
			return zero, err
		}
	case *float64:
		switch cmd := cmder.(type) {
		case *redis.FloatCmd:
			v, err := cmd.Result()
			*ptr = v
			return zero, err
		case *redis.Cmd:
			v, err := cmd.Float64()
			*ptr = v
			return zero, err
		}
	case *any:
		switch cmd := cmder.(type) {
		case *redis.Cmd:
			v, err := cmd.Result()
			*ptr = v
			return zero, err
		}
	case *[]any:
		switch cmd := cmder.(type) {
		case *redis.SliceCmd:
			v, err := cmd.Result()
			*ptr = v
			return zero, err
		}
	case *[]string:
		switch cmd := cmder.(type) {
		case *redis.StringSliceCmd:
			v, err := cmd.Result()
			*ptr = v
			return zero, err
		}
	case *[]bool:
		switch cmd := cmder.(type) {
		case *redis.BoolSliceCmd:
			v, err := cmd.Result()
			*ptr = v
			return zero, err
		}
	case *[]float64:
		switch cmd := cmder.(type) {
		case *redis.FloatSliceCmd:
			v, err := cmd.Result()
			*ptr = v
			return zero, err
		}
	case *[]redis.Z:
		switch cmd := cmder.(type) {
		case *redis.ZSliceCmd:
			v, err := cmd.Result()
			*ptr = v
			return zero, err
		}
	case *[]redis.XMessage:
		switch cmd := cmder.(type) {
		case *redis.XMessageSliceCmd:
			v, err := cmd.Result()
			*ptr = v
			return zero, err
		}
	case *[]redis.XStream:
		switch cmd := cmder.(type) {
		case *redis.XStreamSliceCmd:
			v, err := cmd.Result()
			*ptr = v
			return zero, err
		}
	case *map[string]string:
		switch cmd := cmder.(type) {
		case *redis.MapStringStringCmd:
			v, err := cmd.Result()
			*ptr = v
			return zero, err
		}
	}

	// 动态后备：尝试通过反射/接口获取
	if r, ok := cmder.(interface{ Result() (T, error) }); ok {
		return r.Result()
	}
	if r, ok := cmder.(interface{ Result() (any, error) }); ok {
		val, err := r.Result()
		if err != nil {
			return zero, err
		}
		if typed, ok := val.(T); ok {
			return typed, nil
		}
	}

	return zero, newErr(KindNotExecuted, "unsupported ticket result extraction for type %T", zero)
}
