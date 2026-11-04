package nadis

import (
	"context"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// snowflake.go —— 雪花 ID 生成器（对照 Rust snowflake.rs / Java JdkSnowflake）。
//
// ID 位布局（从高到低）：[ timestamp ][ workerId(workerIDBits) ][ seq(seqBits) ]
//   id = (lastTs << shift) | (workerID << seqBits) | seq，  shift = workerIDBits + seqBits
// 默认 workerIDBits=6, seqBits=6, baseTime=1704038400000(2024-01-01 UTC) → 64 实例 / 64 ID 每毫秒。
//
// 两部分：① 纯算法 Snowflake（进程内，Mutex 保护 (lastTs,seq)，逐位复刻 Java）；
//        ② Redis ZSET 原子分配 workerId（多节点取号，Lua 单次执行杜绝竞态）。

// snowflakeBaseTime 默认基础时间戳（2024-01-01 UTC，epoch ms）。
const snowflakeBaseTime int64 = 1_704_038_400_000

// Snowflake 是纯算法雪花生成器（无 redis 依赖）。线程安全：内部 Mutex 保护 (lastTs,seq)。
type Snowflake struct {
	totalShift      uint  // workerIDBits + seqBits
	maxSeq          int64 // (1<<seqBits) - 1
	baseTime        int64 // epoch ms 偏移
	shiftedWorkerID int64 // workerID << seqBits（预算，避免每次位移）

	mu     sync.Mutex
	lastTs int64
	seq    int64
}

// checkBits 校验位长（对照 Java 构造前三条 check）。
func checkBits(workerIDBits, seqBits uint) error {
	if workerIDBits < 1 || workerIDBits > 15 {
		return newErr(KindConfig, "worker_id_bits 必须在 [1,15]，实际 %d", workerIDBits)
	}
	if seqBits < 3 || seqBits > 21 {
		return newErr(KindConfig, "seq_bits 必须在 [3,21]，实际 %d", seqBits)
	}
	if workerIDBits+seqBits > 22 {
		return newErr(KindConfig, "worker_id_bits + seq_bits 必须 <=22，实际 %d", workerIDBits+seqBits)
	}
	return nil
}

// NewSnowflake 全参构造 + 同款校验（对照 Java JdkSnowflake(workerId, baseTime, workerIdBits, seqBits)）。
func NewSnowflake(workerID, baseTime int64, workerIDBits, seqBits uint) (*Snowflake, error) {
	if err := checkBits(workerIDBits, seqBits); err != nil {
		return nil, err
	}
	maxWorkerID := (int64(1) << workerIDBits) - 1
	if workerID < 0 || workerID > maxWorkerID {
		return nil, newErr(KindConfig, "worker_id 必须在 [0,%d]，实际 %d", maxWorkerID, workerID)
	}
	return &Snowflake{
		totalShift:      workerIDBits + seqBits,
		maxSeq:          (int64(1) << seqBits) - 1,
		baseTime:        baseTime,
		shiftedWorkerID: workerID << seqBits,
	}, nil
}

// NewSnowflakeDefaultBits 默认配置（workerIDBits=6, seqBits=6, baseTime=2024-01-01）+ 指定 workerId。
func NewSnowflakeDefaultBits(workerID int64) (*Snowflake, error) {
	return NewSnowflake(workerID, snowflakeBaseTime, 6, 6)
}

// nowMs 当前 epoch 毫秒（= Java System.currentTimeMillis()）。
func nowMs() int64 { return time.Now().UnixMilli() }

// Generate 生成一个 ID（对照 Java generate()）。
func (s *Snowflake) Generate() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.nextID()
}

// GenerateN 批量生成 c 个 ID，只加一次锁（对照 Java generate(int c)）。c<=0 → 空切片。
func (s *Snowflake) GenerateN(c int) []int64 {
	// c<=0 提前返回：make([]int64,0,c) 对负 c 会 panic（Rust 用 usize 类型层面杜绝，Go 需手挡）。
	if c <= 0 {
		return []int64{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]int64, 0, c)
	for i := 0; i < c; i++ {
		out = append(out, s.nextID())
	}
	return out
}

// nextID 核心三分支（须持锁；逐字复刻 Java nextId）。
func (s *Snowflake) nextID() int64 {
	now := nowMs() - s.baseTime
	switch {
	case now > s.lastTs:
		// 新毫秒，序列归零
		s.lastTs = now
		s.seq = 0
	case s.seq < s.maxSeq:
		// 同毫秒递增（时钟回拨也走这支）
		s.seq++
	default:
		// 序列耗尽（或回拨），向未来借 1ms
		s.lastTs++
		s.seq = 0
	}
	return (s.lastTs << s.totalShift) | s.shiftedWorkerID | s.seq
}

// ==================== Redis ZSET 原子分配 workerId ====================

// allocScript 原子分配 + 首启初始化的 Lua：取最小 workerId、(池空则初始化 [0,maxWorkers-1])、摘除、返回。
// 逐字节复刻 Rust ALLOC_SCRIPT（跨语言互通，绝不改动脚本文本）。
const allocScript = `
local v = redis.call('ZRANGE', KEYS[1], 0, 0)
if #v == 0 then
  for i = 0, tonumber(ARGV[1]) - 1 do redis.call('ZADD', KEYS[1], i, i) end
  v = redis.call('ZRANGE', KEYS[1], 0, 0)
end
redis.call('ZREMRANGEBYRANK', KEYS[1], 0, 0)
return tonumber(v[1])
`

// AllocWorkerID 从 Redis ZSET 池原子分配一个 workerId（对照 Rust alloc_worker_id，池空自动初始化 [0,2^bits-1]）。
// Lua 单次执行，杜绝双节点取同号；1 RTT。
//
// ⚠ 池耗尽语义（同 Java）：池为空时（首启 OR 所有 workerId 都被占用）会重新初始化 [0,2^bits-1]——
// 无法区分这两种情况。若同时运行实例数超过 2^workerIDBits，会重发 0 → workerId 撞号。固有上限，保真照搬。
func AllocWorkerID(ctx context.Context, client redis.UniversalClient, key string, workerIDBits uint) (int64, error) {
	if workerIDBits < 1 || workerIDBits > 15 {
		return 0, newErr(KindConfig, "worker_id_bits 必须在 [1,15]，实际 %d", workerIDBits)
	}
	maxWorkers := int64(1) << workerIDBits
	res, err := client.Eval(ctx, allocScript, []string{key}, maxWorkers).Int64()
	if err != nil {
		return 0, wrapRedis(err, "分配 workerId 失败 key=%s", key)
	}
	return res, nil
}

// WorkerIDLease 是 workerId 租约：持有已分配的 workerId，停机时显式归还到池。
type WorkerIDLease struct {
	client   redis.UniversalClient
	key      string
	workerID int64
}

// WorkerID 返回当前持有的 workerId。
func (l *WorkerIDLease) WorkerID() int64 { return l.workerID }

// Release 归还 workerId 到池（对照 Java Graceful 的 zAdd(key,worker,worker)）。
// 调用方在优雅停机序列里显式调用（Go 无 RAII，不在 finalizer 自动归还）。
func (l *WorkerIDLease) Release(ctx context.Context) error {
	if err := l.client.ZAdd(ctx, l.key, redis.Z{Score: float64(l.workerID), Member: l.workerID}).Err(); err != nil {
		return wrapRedis(err, "归还 workerId=%d 失败", l.workerID)
	}
	return nil
}

// SnowflakeConfig 雪花配置（对照 Java nasa.snowflake / Rust SnowflakeConfig）。
type SnowflakeConfig struct {
	// Qualifier Redis 源标识（由调用方据此挑 client 传入，本结构仅存值）。
	Qualifier string
	// Key workerId 池的 ZSET key。
	Key string
	// BaseTime 基础时间戳（epoch ms）。
	BaseTime int64
	// WorkerIDBits 机器码位长。
	WorkerIDBits uint
	// SeqBits 序列号位长。
	SeqBits uint
}

// DefaultSnowflakeConfig 返回与 Java 对齐的默认配置。
func DefaultSnowflakeConfig() SnowflakeConfig {
	return SnowflakeConfig{
		Key:          "SNOWFLAKE-WORKERS",
		BaseTime:     snowflakeBaseTime,
		WorkerIDBits: 6,
		SeqBits:      6,
	}
}

// BuildLocal 单节点 / 无 redis：workerId = 1（对照 Java isNull(redisProxy)?1:worker(...)）。
func (c SnowflakeConfig) BuildLocal() (*Snowflake, error) {
	return NewSnowflake(1, c.BaseTime, c.WorkerIDBits, c.SeqBits)
}

// BuildWithRedis 分布式：从 redis 池原子分配 workerId，返回 (生成器, 归还租约)。
// 调用方：启动时拿 (sf, lease)，停机时 lease.Release(ctx)。
func (c SnowflakeConfig) BuildWithRedis(ctx context.Context, client redis.UniversalClient) (*Snowflake, *WorkerIDLease, error) {
	// 先校验位长（避免给 redis 初始化坏池），再分配。
	if err := checkBits(c.WorkerIDBits, c.SeqBits); err != nil {
		return nil, nil, err
	}
	workerID, err := AllocWorkerID(ctx, client, c.Key, c.WorkerIDBits)
	if err != nil {
		return nil, nil, err
	}
	sf, err := NewSnowflake(workerID, c.BaseTime, c.WorkerIDBits, c.SeqBits)
	if err != nil {
		return nil, nil, err
	}
	return sf, &WorkerIDLease{client: client, key: c.Key, workerID: workerID}, nil
}
