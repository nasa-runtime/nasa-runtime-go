package nadis

import (
	"context"

	"github.com/redis/go-redis/v9"
)

// EvalOnce 执行一次可能修改 Redis 状态的脚本。
//
// 业务作用：保留原命令的 Cluster 路由，同时禁止在连接回执未知后自动重发有副作用的脚本。
// 参数说明:
//   - ctx：原操作的上下文和期限。
//   - client：已选定的 Redis 物理来源。
//   - script：调用方固定的脚本源码。
//   - keys：Redis Cluster 用于路由的实际键。
//   - arguments：本次脚本参数。
//
// 返回：原 Redis 结果或错误；错误发生后不能据此断定脚本从未执行。
func EvalOnce(ctx context.Context, client redis.UniversalClient, script string, keys []string, arguments ...any) (any, error) {
	if ctx == nil || client == nil || script == "" {
		return nil, newErr(KindConfig, "单次脚本缺少上下文、来源或正文")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	commandArgs := make([]any, 0, 3+len(keys)+len(arguments))
	commandArgs = append(commandArgs, "eval", script, len(keys))
	for _, key := range keys {
		commandArgs = append(commandArgs, key)
	}
	commandArgs = append(commandArgs, arguments...)
	command := redis.NewCmd(ctx, commandArgs...)
	if len(keys) != 0 {
		command.SetFirstKeyPos(3)
	}
	// 回包缺席时保留原执行是否发生的不确定性，不能借 SDK 重试盲目执行第二次。
	if err := client.Process(ctx, redisCommandOnce{Cmd: command}); err != nil {
		return nil, err
	}
	return command.Result()
}
