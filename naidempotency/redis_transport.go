package naidempotency

import (
	"context"

	"github.com/redis/go-redis/v9"
)

// validRedisTransport 业务作用：确保每个存储仅借用一个原物理 Redis 路由，避免在失败后回退到其它数据域。
// 参数说明：
// - client：可选的无重试单节点客户端。
// - cluster：可选的原拓扑来源及主节点连接池。
// 返回：仅配置一个有效传输时为真，无网络操作。
func validRedisTransport(client *redis.Client, cluster *redis.ClusterClient) bool {
	if (client == nil) == (cluster == nil) {
		return false
	}
	if client != nil {
		return validRedisClient(client)
	}
	return validRedisCluster(cluster)
}

// validRedisCluster 业务作用：验证拓扑及其默认节点连接合同，使真实存储调用使用有界上下文。
// 参数说明：
// - cluster：宿主拥有的 Cluster 客户端。
// 返回：禁用默认节点命令重试、拨号和读写期限为正且启用 context 期限时为真，零值拒绝。
func validRedisCluster(cluster *redis.ClusterClient) (valid bool) {
	defer func() {
		if recover() != nil {
			valid = false
		}
	}()
	options := cluster.Options()
	return options != nil && options.MaxRetries == -1 && options.ContextTimeoutEnabled &&
		options.DialTimeout > 0 && options.ReadTimeout > 0 && options.WriteTimeout > 0
}

// command 业务作用：将一次单键操作交给原键槽当前主节点，避免 Cluster 路由器重发可能已执行的命令。
// 参数说明：
// - ctx：原命令与选址使用的共同预算。
// - key：与命令完全一致的单个编码键，用于 Cluster 选址。
// - args：有界单键操作，包含原命令及业务参数。
// 返回：节点完整回执或原失败。同次调用不跟随重定向；已知路由变化只通知原拓扑组件刷新后续选址。
func (s *redisState) command(ctx context.Context, key string, args ...any) (any, error) {
	client := s.client
	if s.cluster != nil {
		node, err := s.cluster.MasterForKey(ctx, key)
		if err != nil {
			return nil, err
		}
		// 宿主可能提供自定义节点连接工厂，实际选中的池须独立复验，不能只依赖 Cluster 默认配置。
		if !validRedisClient(node) {
			return nil, ErrInvalid
		}
		client = node
	}
	result, err := client.Do(ctx, args...).Result()
	if s.cluster != nil && (redis.HasErrorPrefix(err, "MOVED ") || redis.HasErrorPrefix(err, "ASK ") || redis.HasErrorPrefix(err, "READONLY ")) {
		// 拓扑证据变化只影响后续独立请求，原动作保持未确认，不在其它节点重放。
		s.cluster.ReloadState(ctx)
	}
	return result, err
}
