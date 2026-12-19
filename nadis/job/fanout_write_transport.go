package job

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

type fanoutWriteAttempt struct {
	ctx     context.Context
	handler *fanoutHandlerCall
	managed bool
	writing atomic.Bool
}

// String 业务作用：为命令路由和观测提供与 Redis 线上一致的动词。
// 参数说明: 无。
// 返回：固定的 EVAL 命令名，读取名称时不登记发送。
func (*fanoutWriteAttempt) String() string {
	return "eval"
}

// MarshalBinary 业务作用：在实际连接的 RESP 编码入口记录持久命令可能发出，区分进入客户端与进入写入。
// 参数说明: 无。
// 返回：EVAL 的原始动词。原截止已过或受管权威已取消时停止编码。
func (w *fanoutWriteAttempt) MarshalBinary() ([]byte, error) {
	if w.managed && w.handler != nil {
		w.handler.startMu.Lock()
		defer w.handler.startMu.Unlock()
	}
	// 取连接和设置 socket 截止仍消耗原命令窗口；受管通知取消时也不能再登记可能写入。
	if w.managed {
		if err := w.ctx.Err(); err != nil {
			return nil, err
		}
	}
	if deadline, bounded := w.ctx.Deadline(); bounded && !time.Now().Before(deadline) {
		return nil, context.DeadlineExceeded
	}
	w.writing.Store(true)
	return []byte("eval"), nil
}

// eval 业务作用：让持久 EVAL 的连接借用和真正编码使用同一个已授权窗口。
// 参数说明：
// - client：本次持久命令的原借用来源。
// - script：选定的当前或改派代次脚本。
// - keys：原同槽键，首键确定 Cluster 路由。
// - args：本次实际裁决使用的原参数。
// 返回：原客户端回执或错误；编码门禁拒绝时不完成脚本请求。
func (w *fanoutWriteAttempt) eval(client redis.UniversalClient, script string, keys []string, args []any) (any, error) {
	return evalFanoutCommand(w.ctx, client, w, script, keys, args)
}

// evalFanoutCommand 业务作用：在单次同槽 EVAL 上保留编码边界，复用原来源的连接池、路由和中间件。
// 参数说明：
// - ctx：本次读写命令的实际调用窗口。
// - client：配置禁止命令重试和请求内重定向的原借用来源。
// - verb：以原 RESP 动词记录本次命令的实际编码时刻。
// - script：本次已经选定的读写裁决脚本。
// - keys：原脚本的同槽键，第一键确定 Cluster 路由。
// - args：本次冻结的脚本参数，保持原顺序和编码。
// 返回：源客户端回执或原错误，保留 EVAL 固定的 NOSCRIPT 分类。
func evalFanoutCommand(ctx context.Context, client redis.UniversalClient, verb any, script string, keys []string, args []any) (any, error) {
	packet := make([]any, 0, 3+len(keys)+len(args))
	packet = append(packet, verb, script, len(keys))
	for _, key := range keys {
		packet = append(packet, key)
	}
	packet = append(packet, args...)
	cmd := redis.NewCmd(ctx, packet...)
	if len(keys) != 0 {
		cmd.SetFirstKeyPos(3)
	}
	if err := client.Process(ctx, cmd); err != nil {
		if redis.HasErrorPrefix(err, "NOSCRIPT") {
			return nil, redis.ErrNoScript
		}
		return nil, err
	}
	return cmd.Result()
}

// refusal 业务作用：只在本次命令尚未编码 EVAL 动词且收到确定的拒绝时撤销发送责任。
// 参数说明：
// - err：源客户端返回的真实错误。
// 返回：确定的连接池拒绝为 ErrSourceBusy，本次实际上下文到期为 ErrLayoutContext。其它错误返回 nil，由调用者保留原未决语义。
func (w *fanoutWriteAttempt) refusal(err error) error {
	if err == nil || w.writing.Load() {
		return nil
	}
	if err == redis.ErrPoolTimeout {
		return ErrSourceBusy
	}
	if cause := w.ctx.Err(); cause != nil && errors.Is(err, cause) {
		return ErrLayoutContext
	}
	if deadline, _ := w.ctx.Deadline(); errors.Is(err, context.DeadlineExceeded) && !time.Now().Before(deadline) {
		return ErrLayoutContext
	}
	return nil
}
