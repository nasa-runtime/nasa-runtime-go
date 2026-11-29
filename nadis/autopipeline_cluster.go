package nadis

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/redis/go-redis/v9"
)

const autoPipelineKeylessAnchor = "nasa:autopipeline:keyless"

type autoPipelineNode struct {
	client *redis.Client
	err    error
}

// flushClusterBatch 业务作用：将批内命令按其实际主节点隔离派发，使不同主节点各自提供独立回执。
// 参数说明：
// - ctx：原后台任务的选址和传输期限。
// - cluster：原 Redis 来源持有的主节点拓扑和连接池。
// - batch：屏障以前或单条屏障的已接纳命令。
// 返回：等待本批中所有主节点的实际派发结束，单节点的传输缺失只覆盖该节点。
func (ap *AutoPipeline) flushClusterBatch(ctx context.Context, cluster *redis.ClusterClient, batch []apJob) {
	ap.commandInfoChecked = false
	nodes := make(map[uint16]autoPipelineNode)
	batches := make(map[*redis.Client][]apJob)
	failures := make([]error, len(batch))

	// 先解析整批再移交远端，选址过程中退出时仍有单一完成责任。
	for index, job := range batch {
		key, err := ap.clusterKey(ctx, cluster, job)
		if err == nil {
			slot := RedisSlot([]byte(key))
			node, found := nodes[slot]
			if !found {
				node.client, node.err = cluster.MasterForKey(ctx, key)
				nodes[slot] = node
			}
			if node.err == nil {
				batches[node.client] = append(batches[node.client], job)
				continue
			}
			err = node.err
		}
		failures[index] = &NedisError{
			Kind:    KindNotExecuted,
			Msg:     "微批命令未取得主节点",
			Wrapped: err,
		}
	}
	for index, failure := range failures {
		if failure != nil {
			ap.finishCommands(batch[index:index+1], failure, nil)
		}
	}
	var physical sync.WaitGroup
	for node, jobs := range batches {
		physical.Go(func() {
			ap.runClusterBatch(ctx, cluster, node, jobs)
		})
	}
	physical.Wait()
}

// runClusterBatch 业务作用：等待单个主节点的物理结果，任何重定向证据只用于刷新后续拓扑。
// 参数说明：
// - ctx：后台任务的原传输范围。
// - cluster：拥有节点拓扑的原来源。
// - node：已选定的主节点连接池。
// - jobs：同节点内按入队顺序排列的命令。
// 返回：向原提交者交付回执；异常退出收回准入，其他已派发节点仍须退出。
func (ap *AutoPipeline) runClusterBatch(ctx context.Context, cluster *redis.ClusterClient, node *redis.Client, jobs []apJob) {
	completed := false
	defer func() {
		_ = recover()
		if !completed {
			// 单节点后台异常不能继续接纳命令，也不能用另一主节点的回复覆盖这批责任。
			ap.Abort()
			ap.finishBatch(jobs, newErr(KindExecutionUnknown, "主节点微批任务未取得完整回执"), nil)
		}
	}()
	if err := ctx.Err(); err != nil {
		ap.finishCommands(jobs, &NedisError{
			Kind:    KindNotExecuted,
			Msg:     "主节点微批中止前未派发",
			Wrapped: err,
		}, nil)
		completed = true
		return
	}
	refresh := ap.flushNodeBatch(ctx, node, jobs)
	completed = true
	if refresh {
		// 原 MOVED、ASK 或角色变化的回复已经交付。后续入队的命令可以看见新拓扑。
		cluster.ReloadState(ctx)
	}
}

// clusterKey 业务作用：找出用于 Redis Cluster 选址的实际首键，并为无键命令选择固定的拓扑入口。
// 参数说明：
// - ctx：目录读取与选址的后台期限。
// - cluster：命令将实际使用的 Redis 来源。
// - job：已冻结且通过非阻塞校验的命令。
// 返回：首键或无键入口的路由键；无法完成必要的动态键定位时报告未派发原因。
func (ap *AutoPipeline) clusterKey(ctx context.Context, cluster *redis.ClusterClient, job apJob) (string, error) {
	name := strings.ToLower(job.args[0].(string))
	if len(job.args) == 1 {
		return autoPipelineKeylessAnchor, nil
	}
	switch name {
	case "ping", "echo", "publish":
		return autoPipelineKeylessAnchor, nil
	case "eval", "evalsha", "eval_ro", "evalsha_ro", "fcall", "fcall_ro":
		if len(job.args) >= 4 {
			if keys, err := strconv.ParseUint(job.args[2].(string), 10, 64); err == nil && keys != 0 {
				return job.args[3].(string), nil
			}
		}
		return autoPipelineKeylessAnchor, nil
	case "xread", "xreadgroup":
		grouped := name == "xreadgroup"
		args := job.args[1:]
		if grouped {
			args = args[3:]
		}
		position, _ := autoPipelineStreamKey(args, grouped)
		if position < len(args) {
			return args[position].(string), nil
		}
		return autoPipelineKeylessAnchor, nil
	}
	if ap.commandInfo == nil && !ap.commandInfoChecked {
		ap.commandInfoChecked = true
		node, err := cluster.MasterForKey(ctx, autoPipelineKeylessAnchor)
		if err == nil {
			info, probeErr := node.Command(ctx).Result()
			var server redis.Error
			if probeErr == nil {
				ap.commandInfo = info
			} else if errors.As(probeErr, &server) {
				// 某些来源只授权业务命令。保留首参数估槽，实际节点负责检查命令和路由。
				ap.commandInfo = make(map[string]*redis.CommandInfo)
			}
		}
	}
	info := ap.commandInfo[name]
	if info == nil {
		return job.args[1].(string), nil
	}
	if slices.Contains(info.Flags, "movablekeys") {
		node, err := cluster.MasterForKey(ctx, autoPipelineKeylessAnchor)
		if err != nil {
			return "", err
		}
		keys, err := node.CommandGetKeys(ctx, job.args...).Result()
		if err != nil {
			return "", err
		}
		if len(keys) != 0 {
			return keys[0], nil
		}
	}
	if position := int(info.FirstKeyPos); position > 0 && position < len(job.args) {
		return job.args[position].(string), nil
	}
	return autoPipelineKeylessAnchor, nil
}
