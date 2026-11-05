package nadis

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// snowflakeBaseTime 是 ID 空间的默认业务纪元，单位为 Unix 毫秒。
const snowflakeBaseTime int64 = 1_704_038_400_000

// Snowflake 是纯本地生成器；调用方须证明 workerId 独占及重启后逻辑时间不重叠。
// 并发调用共享互斥状态；本类型不提供跨进程分配、持久化或撤销能力。
type Snowflake struct {
	totalShift      uint  // workerIDBits + seqBits
	maxSeq          int64 // (1<<seqBits) - 1
	baseTime        int64 // epoch ms 偏移
	shiftedWorkerID int64 // workerID << seqBits（预算，避免每次位移）

	mu     sync.Mutex
	lastTs int64
	seq    int64
}

// checkBits 的业务作用：限制位布局，使 worker 和序列字段保留约定的时间位空间。
// 参数说明:
//   - workerIDBits: worker 编号位宽。
//   - seqBits: 每个逻辑毫秒内的序列位宽。
//
// 返回: 位宽分别有效且总和不超过 22 时成功，否则返回配置错误。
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

// NewSnowflake 的业务作用：为调用方已独占的 worker 编号构造本地生成状态。
// 参数说明:
//   - workerID: 当前 ID 空间内已确认独占的编号。
//   - baseTime: 业务纪元，单位为 Unix 毫秒。
//   - workerIDBits: worker 编号位宽。
//   - seqBits: 每个逻辑毫秒内的序列位宽。
//
// 返回: 位宽与编号合法时返回生成器；本入口不验证历史编号使用或逻辑时间上界。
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

// NewSnowflakeDefaultBits 的业务作用：为独占编号使用默认业务纪元和六位 worker/序列布局。
// 参数说明:
//   - workerID: 由调用方保证独占的编号。
//
// 返回: 合法编号对应的本地生成器，否则返回配置错误。
func NewSnowflakeDefaultBits(workerID int64) (*Snowflake, error) {
	return NewSnowflake(workerID, snowflakeBaseTime, 6, 6)
}

// nowMs 的业务作用：为本地 ID 时间字段读取墙钟。
// 参数说明: 无。
// 返回: 当前 Unix 毫秒；回拨由生成状态维持逻辑递增。
func nowMs() int64 {
	return time.Now().UnixMilli()
}

// Generate 的业务作用：在共享生成状态中分配下一个本地 ID。
// 参数说明: 无。
// 返回: 按当前布局递增的 ID；调用方须保证时间字段不越过有符号上界。
func (s *Snowflake) Generate() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.nextID()
}

// GenerateN 的业务作用：在同一个互斥区间内连续分配本地 ID。
// 参数说明:
//   - c: 分配数量；调用方须按业务容量限制正值。
//
// 返回: 非正数得到空切片，正数得到分配序列；本入口没有独立的批量内存上限。
func (s *Snowflake) GenerateN(c int) []int64 {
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

// nextID 的业务作用：在持锁状态下以逻辑毫秒维持同一 worker 的序列递增。
// 参数说明: 无。
// 返回: 更新生成状态后的 ID；序列耗尽时借用下一逻辑毫秒。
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

// ErrWorkerNamespaceRequired 表示自动初始化和回收的旧 workerId 池不再提供分配。
var ErrWorkerNamespaceRequired = errors.New("nadis: explicit non-reusing worker namespace required")

// AllocWorkerID 的业务作用：拒绝无法区分首次使用与容量耗尽的自动 workerId 池。
// 参数说明:
//   - ctx: 原调用 context；拒绝路径不执行 I/O。
//   - client: 原 Redis 客户端；拒绝路径不会访问。
//   - key: 原池名称；不会据此初始化或修改任何键。
//   - workerIDBits: 原 worker 位宽；不授予初始化或分配资格。
//
// 返回: 始终返回 ErrWorkerNamespaceRequired，不分配编号。
func AllocWorkerID(ctx context.Context, client redis.UniversalClient, key string, workerIDBits uint) (int64, error) {
	return 0, ErrWorkerNamespaceRequired
}

// WorkerIDLease 是已消耗编号的凭证；释放不会使编号重新进入可分配集合。
type WorkerIDLease struct {
	workerID int64
}

// WorkerID 的业务作用：读取本次领取的编号，不授予重建其它生成器的独占证明。
// 参数说明: 无。
// 返回: 凭证保存的 workerId。
func (l *WorkerIDLease) WorkerID() int64 {
	return l.workerID
}

// Release 的业务作用：结束凭证使用时保留编号的永久占用，防止旧生成器与新实例复用编号。
// 参数说明:
//   - ctx: 保留既有调用签名；本操作没有网络等待。
//
// 返回: 幂等成功，不写 Redis，也不关闭调用方持有的纯本地生成器。
func (l *WorkerIDLease) Release(ctx context.Context) error {
	return nil
}

// SnowflakeConfig 描述业务纪元、位布局及分配来源。
type SnowflakeConfig struct {
	// Qualifier Redis 源标识（由调用方据此挑 client 传入，本结构仅存值）。
	Qualifier string
	// Key 分配来源名称；名称本身不授予创建账本的权限。
	Key string
	// BaseTime 基础时间戳（epoch ms）。
	BaseTime int64
	// WorkerIDBits 机器码位长。
	WorkerIDBits uint
	// SeqBits 序列号位长。
	SeqBits uint
}

// DefaultSnowflakeConfig 的业务作用：提供默认业务纪元及六位 worker/序列布局。
// 参数说明: 无。
// 返回: 独立配置值；默认配置不证明 ID 空间尚未使用。
func DefaultSnowflakeConfig() SnowflakeConfig {
	return SnowflakeConfig{
		Key:          "SNOWFLAKE-WORKERS",
		BaseTime:     snowflakeBaseTime,
		WorkerIDBits: 6,
		SeqBits:      6,
	}
}

// BuildLocal 的业务作用：为已证明独占 ID 空间的进程创建固定 workerId 为 1 的生成器。
// 参数说明: 无。
// 返回: 位布局合法时返回本地生成器；不能用于同号多实例或未经历史时间核对的重启。
func (c SnowflakeConfig) BuildLocal() (*Snowflake, error) {
	return NewSnowflake(1, c.BaseTime, c.WorkerIDBits, c.SeqBits)
}

// BuildWithRedis 的业务作用：阻止业务启动自动重建缺失或耗尽的 workerId 池。
// 参数说明:
//   - ctx: 原启动 context；拒绝路径不执行 I/O。
//   - client: 原 Redis 客户端；不会访问或回退到本地 workerId。
//
// 返回: 始终返回 ErrWorkerNamespaceRequired，没有生成器或领取凭证。
func (c SnowflakeConfig) BuildWithRedis(ctx context.Context, client redis.UniversalClient) (*Snowflake, *WorkerIDLease, error) {
	return nil, nil, ErrWorkerNamespaceRequired
}
