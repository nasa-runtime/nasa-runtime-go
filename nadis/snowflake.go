package nadis

import (
	"context"
	"errors"
	"math"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// snowflakeBaseTime 是 ID 空间的默认业务纪元，单位为 Unix 毫秒。
const snowflakeBaseTime int64 = 1_704_038_400_000

// Snowflake 是纯本地生成器；调用方须证明 workerId 独占及重启后逻辑时间不重叠。
// 并发调用共享互斥状态，构造后不得复制。
type Snowflake struct {
	totalShift      uint  // workerIDBits + seqBits
	maxSeq          int64 // (1<<seqBits) - 1
	baseTime        int64 // epoch ms 偏移
	shiftedWorkerID int64 // workerID << seqBits（预算，避免每次位移）

	mu       sync.Mutex
	position snowflakePosition
}

type snowflakePosition struct {
	lastTs int64
	seq    int64
}

// ValidateSnowflakeBits 的业务作用：限制位布局，使 worker 和序列字段保留约定的时间位空间。
// 参数说明:
//   - workerIDBits: worker 编号位宽。
//   - seqBits: 每个逻辑毫秒内的序列位宽。
//
// 返回: 位宽分别有效且总和不超过 22 时成功，否则返回配置错误。
func ValidateSnowflakeBits(workerIDBits, seqBits uint) error {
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
// 返回: 位宽、编号与当前相对时间可编码时返回生成器。历史编号的独占边界由调用方保证。
func NewSnowflake(workerID, baseTime int64, workerIDBits, seqBits uint) (*Snowflake, error) {
	if err := ValidateSnowflakeBits(workerIDBits, seqBits); err != nil {
		return nil, err
	}
	maxWorkerID := (int64(1) << workerIDBits) - 1
	if workerID < 0 || workerID > maxWorkerID {
		return nil, newErr(KindConfig, "worker_id 必须在 [0,%d]，实际 %d", maxWorkerID, workerID)
	}
	generator := &Snowflake{
		totalShift:      workerIDBits + seqBits,
		maxSeq:          (int64(1) << seqBits) - 1,
		baseTime:        baseTime,
		shiftedWorkerID: workerID << seqBits,
	}
	// 先核对当前时间字段再交付发号权，已经耗尽的布局不能通过移位回绕继续使用。
	if _, err := generator.elapsed(nowMs()); err != nil {
		return nil, err
	}
	return generator, nil
}

// NewSnowflakeDefaultBits 的业务作用：为独占编号使用默认业务纪元和六位 worker/序列布局。
// 参数说明:
//   - workerID: 由调用方保证独占的编号。
//
// 返回: 当前时间可编码且编号合法时返回本地生成器，否则返回对应错误。
func NewSnowflakeDefaultBits(workerID int64) (*Snowflake, error) {
	return NewSnowflake(workerID, snowflakeBaseTime, 6, 6)
}

// nowMs 的业务作用：为本地 ID 时间字段读取墙钟。
// 参数说明: 无。
// 返回: 当前 Unix 毫秒；回拨由生成状态维持逻辑递增。
func nowMs() int64 {
	return time.Now().UnixMilli()
}

// Generate 的业务作用：在共享状态中分配一个本地 ID，供失败时终止的调用方使用。
// 参数说明: 无。
// 返回: 按当前布局递增的非负 ID，时间域耗尽时 panic。
func (s *Snowflake) Generate() int64 {
	id, err := s.TryGenerate()
	if err != nil {
		panic(err)
	}
	return id
}

// TryGenerate 的业务作用：在共享状态中安全取得一次本地发号。
// 参数说明: 无。
// 返回: 成功时交付非负 ID 并推进原状态，时间上界失败时保留状态。
func (s *Snowflake) TryGenerate() (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.nextID(&s.position, nowMs())
}

// GenerateN 的业务作用：连续分配本地 ID，供必须完整取得批次的调用方使用。
// 参数说明:
//   - c: 分配数量；调用方须按业务容量限制正值。
//
// 返回: 非正数得到空切片，正数得到完整批次。时间域耗尽时 panic，原状态保持。
func (s *Snowflake) GenerateN(c int) []int64 {
	if c <= 0 {
		return []int64{}
	}
	ids, err := s.TryGenerateN(c)
	if err != nil {
		panic(err)
	}
	return ids
}

// TryGenerateN 的业务作用：在原互斥区间生成并原子发布整批本地 ID。
// 参数说明：
// - count：要分配的数量，调用方限制业务批量内存，零返回空切片。
// 返回：整个批次均可表达时交付并推进状态，负数或任一个时间越界时返回错误且保留原状态。
func (s *Snowflake) TryGenerateN(count int) ([]int64, error) {
	if count < 0 {
		return nil, ErrSnowflakeBatch
	}
	if count == 0 {
		return []int64{}, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	position := s.position
	out := make([]int64, count)
	for index := range out {
		id, err := s.nextID(&position, nowMs())
		if err != nil {
			return nil, err
		}
		out[index] = id
	}
	// 先完成所有位域检查再发布候选状态，失败批次没有消耗一部分可用序列。
	s.position = position
	return out, nil
}

// elapsed 业务作用：计算可以写入 ID 时间域的相对毫秒。
// 参数说明：
// - wall：当前系统 Unix 毫秒。
// 返回：未来纪元的相对值按零处理，真实差值超出时间域时拒绝。
func (s *Snowflake) elapsed(wall int64) (int64, error) {
	if wall <= s.baseTime {
		return 0, nil
	}
	// 两个有符号时间跨零时差值可能超过 int64，先按无符号精确差值核对布局。
	distance := uint64(wall) - uint64(s.baseTime)
	if distance > uint64(math.MaxInt64>>s.totalShift) {
		return 0, ErrSnowflakeTimeRange
	}
	return int64(distance), nil
}

// nextID 的业务作用：在原生成锁内推进同一 worker 的逻辑毫秒与序列。
// 参数说明：
// - position：原状态或本批私有候选。
// - wall：本次申请观察到的 Unix 毫秒。
// 返回：非负 ID。墙钟或下一逻辑毫秒越界时保留输入状态。
func (s *Snowflake) nextID(position *snowflakePosition, wall int64) (int64, error) {
	now, err := s.elapsed(wall)
	if err != nil {
		return 0, err
	}
	switch {
	case now > position.lastTs:
		position.lastTs = now
		position.seq = 0
	case position.seq < s.maxSeq:
		position.seq++
	default:
		// 回拨或序列耗尽时只能前进到仍可编码的毫秒，禁止符号位回绕产生重叠 ID。
		if position.lastTs >= math.MaxInt64>>s.totalShift {
			return 0, ErrSnowflakeTimeRange
		}
		position.lastTs++
		position.seq = 0
	}
	return position.lastTs<<s.totalShift | s.shiftedWorkerID | position.seq, nil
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
// 返回: 位布局与当前时间可编码时返回本地生成器，依赖调用方保证同一编号和历史时间独占。
func (c SnowflakeConfig) BuildLocal() (*Snowflake, error) {
	return c.BuildLocalWithWorkerID(1)
}

// BuildLocalWithWorkerID 业务作用：在配置指定的时间和位布局内构造显式编号的本地生成器，不访问分配账本。
// 参数说明：
// - workerID：宿主已确认独占且历史时间域不会重叠的编号，可取零。
// 返回：编号、位宽及相对时间可编码时交付生成器，条件不满足时拒绝发号。
func (c SnowflakeConfig) BuildLocalWithWorkerID(workerID int64) (*Snowflake, error) {
	return NewSnowflake(workerID, c.BaseTime, c.WorkerIDBits, c.SeqBits)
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
