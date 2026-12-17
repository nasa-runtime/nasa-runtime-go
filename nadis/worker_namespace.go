package nadis

import (
	"context"
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/redis/go-redis/v9"
)

// WorkerIDNamespace 绑定非复用账本身份与已由管理方确认不重叠的编号范围。
// Incarnation 不进入 ID 位编码；更换身份或键名不能证明另一个 ID 空间尚未使用。
type WorkerIDNamespace struct {
	Incarnation   string
	FirstWorkerID int64
	LastWorkerID  int64
}

// WorkerNamespaceOutcome 区分发出前拒绝、服务器明确拒绝与无法确认的账本写入。
type WorkerNamespaceOutcome string

const (
	WorkerNotSent  WorkerNamespaceOutcome = "NotSent"
	WorkerRejected WorkerNamespaceOutcome = "Rejected"
	WorkerUnknown  WorkerNamespaceOutcome = "Unknown"
)

var (
	ErrWorkerNamespaceConfig = errors.New("nadis: invalid worker namespace configuration")
	ErrWorkerNamespaceClient = errors.New("nadis: worker namespace requires bounded I/O and disabled command retries")
	ErrWorkerNamespaceBudget = errors.New("nadis: worker namespace requires a context deadline")
)

// WorkerNamespaceError 不把未知领取视为可回收；底层原因只通过 Unwrap 显式读取。
type WorkerNamespaceError struct {
	Outcome WorkerNamespaceOutcome
	cause   error
}

// Error 的业务作用：对外提供不含键名、账本内容和连接信息的失败分类。
// 参数说明: 无。
// 返回: 稳定的账本操作分类。
func (e WorkerNamespaceError) Error() string {
	return "nadis: worker namespace " + string(e.Outcome)
}

// GoString 的业务作用：避免详细格式化展开底层网络或服务器错误。
// 参数说明: 无。
// 返回: 与普通错误相同的稳定分类。
func (e WorkerNamespaceError) GoString() string {
	return e.Error()
}

// Unwrap 的业务作用：允许调用方识别取消与基础设施原因，不用解析分类文本。
// 参数说明: 无。
// 返回: 原始原因，可能包含服务端或连接信息，应由调用方按规则脱敏。
func (e WorkerNamespaceError) Unwrap() error {
	return e.cause
}

const initializeWorkerNamespace = `
if redis.call('EXISTS', KEYS[1]) ~= 0 then
    return redis.error_reply('worker namespace already exists')
end
redis.call('HSET', KEYS[1], 'incarnation', ARGV[1], 'config', ARGV[2], 'next', ARGV[3], 'last', ARGV[4])
return 1
`

const allocateWorkerNamespace = `
local meta = redis.call('HMGET', KEYS[1], 'incarnation', 'config', 'next', 'last')
if meta[1] ~= ARGV[1] or meta[2] ~= ARGV[2] or not meta[3] or not meta[4] then
    return redis.error_reply('worker namespace missing or configuration mismatch')
end
local next = tonumber(meta[3])
local last = tonumber(meta[4])
if not next or not last or next ~= math.floor(next) or last ~= math.floor(last)
    or next < tonumber(ARGV[3]) or last ~= tonumber(ARGV[4]) or next > last then
    return redis.error_reply('worker namespace exhausted or invalid')
end
redis.call('HSET', KEYS[1], 'next', next + 1)
return next
`

// identity 的业务作用：冻结一次操作的位布局与编号范围，防止用相同账本混合不同 ID 编码。
// 参数说明:
//   - config: 业务纪元、位宽与分配键前缀。
//
// 返回: 与共享账本逐字比较的配置串；非法身份、键、位宽或范围在 I/O 前拒绝。
func (n WorkerIDNamespace) identity(config SnowflakeConfig) (string, error) {
	if n.Incarnation == "" || len(n.Incarnation) > 128 || !utf8.ValidString(n.Incarnation) ||
		config.Key == "" || len(config.Key) > 4096 || !utf8.ValidString(config.Key) {
		return "", ErrWorkerNamespaceConfig
	}
	if err := ValidateSnowflakeBits(config.WorkerIDBits, config.SeqBits); err != nil {
		return "", ErrWorkerNamespaceConfig
	}
	if n.FirstWorkerID < 0 || n.LastWorkerID < n.FirstWorkerID || n.LastWorkerID >= int64(1)<<config.WorkerIDBits {
		return "", ErrWorkerNamespaceConfig
	}
	return fmt.Sprintf("snowflake:%d:%d:%d:%d:%d", config.BaseTime, config.WorkerIDBits, config.SeqBits, n.FirstWorkerID, n.LastWorkerID), nil
}

// Initialize 的业务作用：由独立管理动作创建此前未使用的非复用编号账本，不覆盖已有记录。
// 参数说明:
//   - ctx: 带明确期限的管理调用 context。
//   - client: 具有初始化权限的客户端，须禁用命令重试并启用 context I/O 期限。
//   - config: 管理方批准的业务纪元、位布局与键前缀。
//
// 返回: 新账本确认创建时为 nil；已有账本拒绝；响应不明保留 Unknown，不能删除后重建。
// 管理方必须用账本外的历史证据确认整个 ID 空间未使用；Redis 键缺失不是初始化证明。
func (n WorkerIDNamespace) Initialize(ctx context.Context, client *redis.Client, config SnowflakeConfig) error {
	// 此处只防止覆盖现有账本；丢失历史后的键缺失不能替代管理方的首次使用证明。
	value, err := n.execute(ctx, client, config, initializeWorkerNamespace)
	if err != nil {
		return err
	}
	if value != 1 {
		return &WorkerNamespaceError{Outcome: WorkerUnknown}
	}
	return nil
}

// Allocate 的业务作用：从匹配的现有账本永久消耗一个编号，不创建缺失账本，也不回收失败领取。
// 参数说明:
//   - ctx: 带明确期限的运行调用 context。
//   - client: 连接到权威账本的客户端，须禁用命令重试并启用 context I/O 期限。
//   - config: 本次预期的业务纪元、位布局与键前缀。
//
// 返回: 确认领取时返回不可回收的凭证；缺失、冲突或耗尽拒绝，响应不明时可能永久损失编号。
func (n WorkerIDNamespace) Allocate(ctx context.Context, client *redis.Client, config SnowflakeConfig) (*WorkerIDLease, error) {
	value, err := n.execute(ctx, client, config, allocateWorkerNamespace)
	if err != nil {
		return nil, err
	}
	if value < n.FirstWorkerID || value > n.LastWorkerID {
		return nil, &WorkerNamespaceError{Outcome: WorkerUnknown}
	}
	return &WorkerIDLease{workerID: value}, nil
}

// execute 的业务作用：以共享 Lua 和冻结参数执行一次账本命令，保留写入响应丢失的责任。
// 参数说明:
//   - ctx: 覆盖取连接与网络读写的调用期限。
//   - client: 宿主持有且不允许注入命令重放 hook 的客户端。
//   - config: 此次账本操作的配置副本。
//   - script: 固定初始化或领取脚本。
//
// 返回: 完整整数响应或分类错误；进入 Eval 后的非服务器错误保守归为 Unknown。
func (n WorkerIDNamespace) execute(
	ctx context.Context,
	client *redis.Client,
	config SnowflakeConfig,
	script string,
) (int64, error) {
	identity, err := n.identity(config)
	if err == nil {
		err = workerNamespaceClient(ctx, client)
	}
	if err != nil {
		return 0, &WorkerNamespaceError{
			Outcome: WorkerNotSent,
			cause:   err,
		}
	}
	// 运行领取只进入匹配校验与永久递增脚本；缺失账本绝不转入管理初始化。
	value, err := client.Eval(
		ctx, script, []string{config.Key + ":non-reusing-workers"},
		n.Incarnation, identity, n.FirstWorkerID, n.LastWorkerID,
	).Int64()
	if err != nil {
		outcome := WorkerUnknown
		var serverError redis.Error
		if errors.As(err, &serverError) {
			outcome = WorkerRejected
		}
		return 0, &WorkerNamespaceError{
			Outcome: outcome,
			cause:   err,
		}
	}
	return value, nil
}

// workerNamespaceClient 的业务作用：在消耗编号前拒绝隐藏命令重试和无界 socket 等待。
// 参数说明:
//   - ctx: 必须有尚未到期的 deadline。
//   - client: 已初始化的 go-redis 单节点客户端；Options 按 SDK 合同只读。
//
// 返回: 时间与重试边界成立时为 nil；非法配置或取消在发送前拒绝。
func workerNamespaceClient(ctx context.Context, client *redis.Client) error {
	if ctx == nil {
		return ErrWorkerNamespaceBudget
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, ok := ctx.Deadline(); !ok {
		return ErrWorkerNamespaceBudget
	}
	if client == nil {
		return ErrWorkerNamespaceClient
	}
	options := client.Options()
	if options.MaxRetries != 0 || !options.ContextTimeoutEnabled || options.DialTimeout <= 0 ||
		options.ReadTimeout <= 0 || options.WriteTimeout <= 0 || options.PoolTimeout <= 0 {
		return ErrWorkerNamespaceClient
	}
	return nil
}
