package nadis

import (
	"context"
	"errors"
	"math"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// MaxSnowflakeBatch 限制一次受管分配的结果内存与持锁工作量，最多产生 512 KiB 的 ID 数据。
const MaxSnowflakeBatch = 65536

// SnowflakeLimits 约束本地生成责任；它不改变共享账本中的 ID 位布局。
type SnowflakeLimits struct {
	MaxBatch       int
	MaxAheadMillis int64
}

var (
	ErrSnowflakeLimits    = errors.New("nadis: invalid managed snowflake limits")
	ErrSnowflakeClosed    = errors.New("nadis: managed snowflake is closed")
	ErrSnowflakeBatch     = errors.New("nadis: snowflake batch exceeds configured capacity")
	ErrSnowflakeTimeRange = errors.New("nadis: snowflake time cannot fit the configured signed layout")
	ErrSnowflakeAhead     = errors.New("nadis: snowflake logical time exceeds allowed clock lead")
)

// ManagedSnowflake 持有一个永久消耗的编号，值复制共享生成状态与关闭权。
// 同一编号不会因关闭重新进入账本；本类型不暴露可复制的独立算法状态。
type ManagedSnowflake struct {
	state *managedSnowflakeState
}

type managedSnowflakeState struct {
	mu       sync.Mutex
	closed   bool
	workerID int64
	baseTime int64
	shift    uint
	seqBits  uint
	maxSeq   int64
	maxTime  int64
	limits   SnowflakeLimits
	lastTime int64
	lastSeq  int64
}

type snowflakeRange struct {
	firstTime int64
	firstSeq  int64
	lastTime  int64
	lastSeq   int64
}

// DefaultSnowflakeLimits 的业务作用：为受管生成提供有界批量与逻辑时间超前额度。
// 参数说明: 无。
// 返回: 单次最多 4096 个 ID，逻辑时间最多领先读取到的墙钟 1000 毫秒。
func DefaultSnowflakeLimits() SnowflakeLimits {
	return SnowflakeLimits{
		MaxBatch:       4096,
		MaxAheadMillis: 1000,
	}
}

// AllocateManaged 的业务作用：先核对生成边界，再永久领取编号并交付可撤销的生成器。
// 参数说明:
//   - ctx: 覆盖领取请求的期限，必须包含 deadline。
//   - client: 通过账本命令策略检查的 Redis 客户端。
//   - config: 预期业务纪元、位布局和账本键前缀。
//   - limits: 最大批量和允许的逻辑时间超前量，构造后冻结。
//
// 返回: 领取确认后返回唯一共享状态的生成器；本地配置失败不消耗编号，未知领取不交付生成器。
func (n WorkerIDNamespace) AllocateManaged(
	ctx context.Context,
	client *redis.Client,
	config SnowflakeConfig,
	limits SnowflakeLimits,
) (*ManagedSnowflake, error) {
	if _, err := n.identity(config); err != nil {
		return nil, err
	}
	state, err := newManagedSnowflake(config, limits)
	if err != nil {
		return nil, err
	}
	lease, err := n.Allocate(ctx, client, config)
	if err != nil {
		return nil, err
	}
	// 编号只有得到权威领取响应后才发布；此后任何关闭或时间拒绝都不能回收编号。
	state.workerID = lease.WorkerID()
	return &ManagedSnowflake{state: state}, nil
}

// newManagedSnowflake 的业务作用：在消耗编号之前建立有界算法状态，并拒绝当前不可表达的时间。
// 参数说明:
//   - config: 已验证位布局的业务纪元与字段宽度。
//   - limits: 批量为 1 至 65536，允许超前量为 0 至 60000 毫秒。
//
// 返回: 未绑定编号的私有状态；配置或当前时间不合法时拒绝。
func newManagedSnowflake(config SnowflakeConfig, limits SnowflakeLimits) (*managedSnowflakeState, error) {
	if limits.MaxBatch < 1 || limits.MaxBatch > MaxSnowflakeBatch || limits.MaxAheadMillis < 0 || limits.MaxAheadMillis > 60000 {
		return nil, ErrSnowflakeLimits
	}
	if err := ValidateSnowflakeBits(config.WorkerIDBits, config.SeqBits); err != nil {
		return nil, err
	}
	shift := config.WorkerIDBits + config.SeqBits
	state := &managedSnowflakeState{
		baseTime: config.BaseTime,
		shift:    shift,
		seqBits:  config.SeqBits,
		maxSeq:   int64(1)<<config.SeqBits - 1,
		maxTime:  math.MaxInt64 >> shift,
		limits:   limits,
	}
	if _, err := state.plan(time.Now().UnixMilli(), 1); err != nil {
		return nil, err
	}
	return state, nil
}

// Generate 的业务作用：在同一关闭与生成临界区中分配一个经过时间边界校验的 ID。
// 参数说明: 无。
// 返回: 成功时推进状态并返回 ID；关闭、时间越界或超前过多时返回错误且不推进状态。
func (s *ManagedSnowflake) Generate() (int64, error) {
	if s == nil || s.state == nil {
		return 0, ErrSnowflakeClosed
	}
	state := s.state
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.closed {
		return 0, ErrSnowflakeClosed
	}
	span, err := state.plan(time.Now().UnixMilli(), 1)
	if err != nil {
		return 0, err
	}
	id := span.firstTime<<state.shift | state.workerID<<state.seqBits | span.firstSeq
	state.lastTime = span.lastTime
	state.lastSeq = span.lastSeq
	return id, nil
}

// GenerateN 的业务作用：先校验整批 ID 的最远时间，再原子发布连续生成状态。
// 参数说明:
//   - count: 0 至配置 MaxBatch 的数量；零表示不分配 ID。
//
// 返回: 整批成功时返回独立切片；任何边界失败返回 nil 和错误，不消耗部分序列。
func (s *ManagedSnowflake) GenerateN(count int) ([]int64, error) {
	if s == nil || s.state == nil {
		return nil, ErrSnowflakeClosed
	}
	state := s.state
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.closed {
		return nil, ErrSnowflakeClosed
	}
	if count < 0 || count > state.limits.MaxBatch {
		return nil, ErrSnowflakeBatch
	}
	if count == 0 {
		return []int64{}, nil
	}
	span, err := state.plan(time.Now().UnixMilli(), count)
	if err != nil {
		return nil, err
	}
	values := make([]int64, count)
	capacity := state.maxSeq + 1
	for index := range values {
		offset := span.firstSeq + int64(index)
		timestamp := span.firstTime + offset/capacity
		sequence := offset % capacity
		values[index] = timestamp<<state.shift | state.workerID<<state.seqBits | sequence
	}
	// 所有边界与结果内存已准备完成后才推进状态，避免失败返回伴随半批序列消耗。
	state.lastTime = span.lastTime
	state.lastSeq = span.lastSeq
	return values, nil
}

// plan 的业务作用：在不修改状态的前提下计算整批范围，拒绝符号位溢出与过度逻辑时间超前。
// 参数说明:
//   - now: 本次临界区读取的 Unix 毫秒墙钟。
//   - count: 已通过批量容量检查的正数量。
//
// 返回: 可完整分配的范围；墙钟早于纪元、差值溢出或末尾越界时拒绝。
func (s *managedSnowflakeState) plan(now int64, count int) (snowflakeRange, error) {
	// 负时间差或整数回绕会改变已使用的 ID 高位，必须在减法和位移之前拒绝。
	if now < s.baseTime || s.baseTime < 0 && now > math.MaxInt64+s.baseTime {
		return snowflakeRange{}, ErrSnowflakeTimeRange
	}
	elapsed := now - s.baseTime
	if elapsed > s.maxTime {
		return snowflakeRange{}, ErrSnowflakeTimeRange
	}
	firstTime, firstSeq := s.lastTime, s.lastSeq
	switch {
	case elapsed > firstTime:
		firstTime = elapsed
		firstSeq = 0
	case firstSeq < s.maxSeq:
		firstSeq++
	default:
		if firstTime >= s.maxTime {
			return snowflakeRange{}, ErrSnowflakeTimeRange
		}
		firstTime++
		firstSeq = 0
	}
	lastOffset := firstSeq + int64(count) - 1
	advance := lastOffset / (s.maxSeq + 1)
	// 校验整批末端，不能在发出部分 ID 后才发现后半批将越过符号位。
	if firstTime > s.maxTime || advance > s.maxTime-firstTime {
		return snowflakeRange{}, ErrSnowflakeTimeRange
	}
	lastTime := firstTime + advance
	if lastTime-elapsed > s.limits.MaxAheadMillis {
		// 回拨和高并发都可能使逻辑时间领先；达到边界后等待墙钟追上，不能继续无界借用未来。
		return snowflakeRange{}, ErrSnowflakeAhead
	}
	return snowflakeRange{
		firstTime: firstTime,
		firstSeq:  firstSeq,
		lastTime:  lastTime,
		lastSeq:   lastOffset % (s.maxSeq + 1),
	}, nil
}

// Close 的业务作用：与发号互斥地永久关闭当前共享生成状态，防止旧句柄在关闭后继续生成。
// 参数说明: 无。
// 返回: 已进入的有界批量完成后关闭；幂等，不访问 Redis，也不回收编号。
func (s *ManagedSnowflake) Close() {
	if s == nil || s.state == nil {
		return
	}
	s.state.mu.Lock()
	// 与生成持有同一把锁，使所有别名在关闭之后都失去继续发号的资格。
	s.state.closed = true
	s.state.mu.Unlock()
}

// WorkerID 的业务作用：读取此生成器永久消耗的编号，供运行期身份核对。
// 参数说明: 无。
// 返回: 不随关闭改变的编号；未构造的零值句柄返回 -1。
func (s *ManagedSnowflake) WorkerID() int64 {
	if s == nil || s.state == nil {
		return -1
	}
	return s.state.workerID
}
