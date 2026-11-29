package nadis

import (
	"context"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
)

// autoPipelineCommand 保留原 Redis 通用解码，同时关闭该批在连接异常后的 SDK 自动重发。
type autoPipelineCommand struct {
	*redis.Cmd
}

// NoRetry 业务作用：通知传输层不能在回执不完整时再次发送已经尝试的原命令。
// 参数说明：无。
// 返回：始终为 true，已写入的命令不会因为回执中断而被自动执行第二次。
func (c autoPipelineCommand) NoRetry() bool {
	return true
}

// flushLoop 业务作用：独占队列并按相同额度处理运行期和停机期的批次。
// 参数说明：
// - ctx：后台传输上下文，只在任务清理或明确中止时取消。
// 返回：正常与异常终态均由唯一后台任务在队列及物理传输退出后发布。
func (ap *AutoPipeline) flushLoop(ctx context.Context) {
	var batch []apJob
	terminal := AutoPipelineFailed
	defer func() {
		// 展开或 Goexit 后仍要收口；已取出的批次可能发出，队列中未移交的命令确定未发送。
		_ = recover()
		ap.BeginShutdown()
		ap.cancel()
		if len(batch) != 0 {
			ap.finishBatch(batch, newErr(KindExecutionUnknown, "微批任务未取得当前批次的完整回执"), nil)
		}
		for {
			job, found, _ := ap.take()
			if !found {
				break
			}
			ap.finishCommands([]apJob{job}, newErr(KindNotExecuted, "微批中止前命令仍在队列"), nil)
		}
		ap.mu.Lock()
		ap.progress.State = terminal
		close(ap.exited)
		ap.mu.Unlock()
	}()

	for ctx.Err() == nil {
		first, found := ap.next(ctx, nil, false)
		if !found {
			if ctx.Err() == nil {
				terminal = AutoPipelineDrained
			}
			return
		}
		batch = append(batch[:0], first)
		if !first.barrier {
			batch = ap.collect(ctx, batch, uint64(first.bytes))
		}

		// 中止发生在派发前时没有物理写入；已进入传输则必须等待原调用给出证据。
		if ctx.Err() != nil {
			ap.finishCommands(batch, newErr(KindNotExecuted, "微批中止前未派发当前批次"), nil)
			batch = nil
			return
		}
		if len(batch) > 1 && batch[len(batch)-1].barrier {
			prior := batch[:len(batch)-1]
			ap.flushBatch(ctx, prior)
			clear(prior)
			batch = batch[len(batch)-1:]
			if ctx.Err() != nil {
				ap.finishCommands(batch, newErr(KindNotExecuted, "微批中止前未派发屏障"), nil)
				batch = nil
				return
			}
		}
		ap.flushBatch(ctx, batch)
		clear(batch)
		batch = batch[:0]
	}
}

// take 业务作用：由唯一 flusher 移交队列中的最早命令，释放相应接纳容量。
// 参数说明：无。
// 返回：取到的命令、是否实际移交，以及仍可等待时的下一次入队通知。
func (ap *AutoPipeline) take() (apJob, bool, <-chan struct{}) {
	ap.mu.Lock()
	defer ap.mu.Unlock()
	if len(ap.queue) != 0 {
		job := <-ap.queue
		ap.progress.Queued--
		ap.progress.QueuedBytes -= uint64(job.bytes)
		ap.progress.InFlight++
		close(ap.space)
		ap.space = make(chan struct{})
		return job, true, nil
	}
	if ap.progress.Accepting {
		return apJob{}, false, ap.data
	}
	return apJob{}, false, nil
}

// next 业务作用：在窗口或容量允许时等待并取得下一条命令，收口后仅排空现存命令。
// 参数说明：
// - ctx：后台中止通知。
// - window：当前批次的到期通知，无窗口时为空。
// - immediate：为真时只取得当前可用命令。
// 返回：取得命令时为 true，窗口结束、队列排干或中止时为 false。
func (ap *AutoPipeline) next(ctx context.Context, window <-chan time.Time, immediate bool) (apJob, bool) {
	for {
		select {
		case <-ctx.Done():
			return apJob{}, false
		case <-window:
			return apJob{}, false
		default:
		}
		job, found, data := ap.take()
		if found || data == nil || immediate {
			return job, found
		}
		select {
		case <-ctx.Done():
			return apJob{}, false
		case <-window:
			return apJob{}, false
		case <-ap.done:
			// 准入已关闭，后续等待窗口只会无谓推迟已受理命令的发送。
			window = nil
		case <-data:
		}
	}
}

// collect 业务作用：按命令数、参数字节和窗口封批，到达屏障后停止收集。
// 参数说明：
// - ctx：后台中止通知。
// - batch：至少含有首条已取出的命令。
// - size：当前批次的参数字节。
// 返回：有序批次，最多以最后一条命令越过字节软上限。
func (ap *AutoPipeline) collect(ctx context.Context, batch []apJob, size uint64) []apJob {
	var window <-chan time.Time
	if ap.cfg.Window != 0 {
		timer := time.NewTimer(ap.cfg.Window)
		defer timer.Stop()
		window = timer.C
	}
	for len(batch) < ap.cfg.MaxBatch && (ap.cfg.MaxBatchBytes <= 0 || size < uint64(ap.cfg.MaxBatchBytes)) {
		job, found := ap.next(ctx, window, ap.cfg.Window == 0)
		if !found {
			break
		}
		batch = append(batch, job)
		size += uint64(job.bytes)
		if job.barrier {
			break
		}
	}
	return batch
}

// flushBatch 业务作用：按源客户端执行单个物理批次，将每条明确回执交给原提交者。
// 参数说明：
// - ctx：该批责任所在后台的传输上下文。
// - batch：本次有序发送的非空命令。
// 返回：没有可信传输结果时为整批报告未知，其它结果由各命令独立给出。
func (ap *AutoPipeline) flushBatch(ctx context.Context, batch []apJob) {
	if cluster, ok := ap.client.(*redis.ClusterClient); ok {
		ap.flushClusterBatch(ctx, cluster, batch)
		return
	}
	ap.flushNodeBatch(ctx, ap.client, batch)
}

// flushNodeBatch 业务作用：在一个已经选定的原节点池内只派发一次有序批次。
// 参数说明：
// - ctx：后台传输的上下文。
// - node：固定的实际发送客户端。
// - batch：此节点本次需要处理的有序物理批次。
// 返回：释放原批次责任，并报告是否收到需要刷新拓扑的确定响应。
func (ap *AutoPipeline) flushNodeBatch(ctx context.Context, node redis.UniversalClient, batch []apJob) bool {
	pipe := node.Pipeline()
	cmds := make([]*redis.Cmd, len(batch))
	for index, job := range batch {
		cmd := redis.NewCmd(ctx, job.args...)
		// 派发前为每条命令封闭重放入口，写入与回执之间断线无法证明远端未执行。
		if err := pipe.Process(ctx, autoPipelineCommand{Cmd: cmd}); err != nil {
			ap.finishBatch(batch, &NedisError{
				Kind:    KindNotExecuted,
				Msg:     "微批未完成本地派发准备",
				Wrapped: err,
			}, nil)
			return false
		}
		cmds[index] = cmd
	}
	_, err := pipe.Exec(ctx)
	var server redis.Error
	if err != nil && !errors.Is(err, redis.Nil) && !errors.As(err, &server) {
		ap.finishBatch(batch, &NedisError{
			Kind:    KindExecutionUnknown,
			Msg:     "微批传输未取得完整回执",
			Wrapped: err,
		}, nil)
		return false
	}
	topologyChanged := false
	for _, cmd := range cmds {
		reply := cmd.Err()
		if redis.HasErrorPrefix(reply, "MOVED ") || redis.HasErrorPrefix(reply, "ASK ") ||
			redis.HasErrorPrefix(reply, "READONLY ") {
			topologyChanged = true
			break
		}
	}
	ap.finishBatch(batch, nil, cmds)
	return topologyChanged
}

// finishBatch 业务作用：登记一次已派发批次的传输进展并完成其中命令的回执。
// 参数说明：
// - batch：已派发命令。
// - failure：覆盖整个批次的异常，可为空。
// - cmds：按原顺序排列的确定回执，传输异常时为空。
// 返回：回执与本地进展已交付，进展不代表远端业务成功。
func (ap *AutoPipeline) finishBatch(batch []apJob, failure error, cmds []*redis.Cmd) {
	ap.mu.Lock()
	ap.progress.Batches++
	if failure != nil {
		ap.progress.FailedBatches++
	}
	ap.mu.Unlock()
	ap.finishCommands(batch, failure, cmds)
}

// finishCommands 业务作用：解除已取出命令的队列责任并向仍可领取的调用方发布独立回执。
// 参数说明：
// - batch：已取出、尚无最终回执的命令。
// - failure：当前这组命令共用的失败证据，可为空。
// - cmds：无共同失败时按原顺序排列的 Redis 结果。
// 返回：每条命令只发布一次，放弃等待或仅入队的调用均不会阻塞 flusher。
func (ap *AutoPipeline) finishCommands(batch []apJob, failure error, cmds []*redis.Cmd) {
	ap.mu.Lock()
	ap.progress.Completed += uint64(len(batch))
	ap.progress.InFlight -= len(batch)
	ap.mu.Unlock()
	for index, job := range batch {
		if job.result == nil {
			continue
		}
		reply := apResult{err: failure}
		if failure == nil {
			reply.val, reply.err = cmds[index].Result()
		}
		job.result <- reply
	}
}
