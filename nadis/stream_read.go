package nadis

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"
)

const maxStreamReadCount = 10_000

// StreamField 保留普通 Stream 事件的物理字段及其原始值。
type StreamField struct {
	Event string
	Raw   []byte
}

// StreamEntry 保留单个 Redis 条目的来源、完整身份和有序事件字段。
type StreamEntry struct {
	Stream string
	ID     string
	Fields []StreamField
}

// ReadStream 业务作用：从指定广播游标读取单个 Stream 的实际 Redis 条目。
// 参数说明：
// - ctx：选址、读取及调用等待的预算。
// - source：原 Redis 客户端或 Cluster。
// - stream：本次读取的唯一来源。
// - cursor：原样传给 Redis 的排他起点；本调用不保存游标。
// - count：单次读取的最大条数，范围 1 至 10000。
// - block：零表示非阻塞，正整数毫秒使用独立物理读取连接。
// 返回：有序条目与重复字段，空轮返回空集合。来源、数量、身份或形状异常时拒绝完整回复。
func ReadStream(ctx context.Context, source redis.UniversalClient, stream, cursor string, count int, block time.Duration) ([]StreamEntry, error) {
	return readStreamOnce(ctx, source, stream, cursor, count, block, "", "")
}

// ReadStreamGroup 业务作用：从已有消费组读取新记录或调用者指定的历史 PEL。
// 参数说明：
// - ctx：选址、物理领取及回执预算。
// - source：原 Redis 来源。
// - stream：唯一的物理 Stream。
// - group：已有消费组名称。
// - consumer：当前消费者身份。
// - cursor：用 > 领取新消息或给定 ID 读取本消费者历史。
// - count：读取最大条数，范围 1 至 10000。
// - block：零表示非阻塞，正整数毫秒使用独立连接。
// 返回：满足来源与身份检查的有序条目。历史已删除正文时保留 ID，发送后连接失败不证明 PEL 未变化。
func ReadStreamGroup(ctx context.Context, source redis.UniversalClient, stream, group, consumer, cursor string, count int, block time.Duration) ([]StreamEntry, error) {
	if group == "" || consumer == "" || !utf8.ValidString(group) || !utf8.ValidString(consumer) {
		return nil, newErr(KindConfig, "Stream 消费组和消费者须为非空 UTF-8")
	}
	return readStreamOnce(ctx, source, stream, cursor, count, block, group, consumer)
}

// AckStream 业务作用：将实际条目身份交给原消费组确认并核对 Redis 返回的确认数量。
// 参数说明：
// - ctx：主节点选址和确认秩序的调用预算。
// - source：原客户端或 Cluster。
// - stream：生成原消息的 Stream。
// - group：需要解除 PEL 责任的已存在分组。
// - ids：实际确认的条目 ID。纯空白值跳过，其它值保持原样。
// 返回：范围为零到实际发送 ID 数量的 Redis 整数。失败或无效回复不证明确认未发生。
func AckStream(ctx context.Context, source redis.UniversalClient, stream, group string, ids ...string) (uint64, error) {
	args := make([]any, 0, 3+len(ids))
	args = append(args, "XACK", stream, group)
	for _, id := range ids {
		if strings.TrimSpace(id) != "" {
			args = append(args, id)
		}
	}
	if len(args) == 3 {
		return 0, nil
	}
	if stream == "" || group == "" || !utf8.ValidString(stream) || !utf8.ValidString(group) {
		return 0, newErr(KindConfig, "Stream 确认来源和分组须为非空 UTF-8")
	}
	node, cluster, err := streamNode(ctx, source, stream)
	if err != nil {
		return 0, err
	}
	return ackStreamOnNode(ctx, node, cluster, args)
}

// ackStreamOnNode 业务作用：按指定来源确认原消费组条目，保留阻塞读取任务的同一物理责任。
// 参数说明：
// - ctx：原确认发送及回执的预算。
// - node：实际节点客户端或原任务独占客户端。
// - cluster：可选原拓扑，只用于刷新后续请求。
// - args：至少包含一个 ID 的完整 XACK 参数。
// 返回：不超过发送数量的实际确认计数或原失败。
func ackStreamOnNode(ctx context.Context, node redis.UniversalClient, cluster *redis.ClusterClient, args []any) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, &NedisError{
			Kind:    KindNotExecuted,
			Msg:     "Stream 确认未发送",
			Wrapped: err,
		}
	}
	// 在真正发送前关闭重发。返回零可以是业务状态，丢失响应不能改写成零。
	cmd := redis.NewCmd(ctx, args...)
	if err := node.Process(ctx, redisCommandOnce{Cmd: cmd}); err != nil {
		refreshStreamRoute(ctx, cluster, err)
		return 0, streamReplyFailure(err, "Stream 确认缺少原回执")
	}
	reply, err := cmd.Result()
	if err != nil {
		refreshStreamRoute(ctx, cluster, err)
		return 0, streamReplyFailure(err, "Stream 确认缺少原回执")
	}
	count, ok := reply.(int64)
	if !ok || count < 0 || count > int64(len(args)-3) {
		return 0, newErr(KindCodec, "Stream 确认回执不是有效的实际计数")
	}
	return uint64(count), nil
}

// readStreamOnce 业务作用：为普通一次读取取得真实路由，阻塞时单独启用可关闭的原连接。
// 参数说明：
// - ctx：调用者读取与回执预算。
// - source：拥有原路由和连接配置的 Redis 客户端。
// - stream：唯一读取目标。
// - cursor：排他起点或新消息标记。
// - count：当前命令的条数上限。
// - block：可选正毫秒读取窗口。
// - group：非空时执行消费组领取。
// - consumer：消费组读取时使用的消费者。
// 返回：完整通过形状和身份验证的条目。阻塞调用退出后只关闭独立连接。
func readStreamOnce(ctx context.Context, source redis.UniversalClient, stream, cursor string, count int,
	block time.Duration, group, consumer string) ([]StreamEntry, error) {
	if stream == "" || !utf8.ValidString(stream) || count < 1 || count > maxStreamReadCount ||
		block < 0 || block%time.Millisecond != 0 {
		return nil, newErr(KindConfig, "Stream 读取来源、数量或阻塞时间无效")
	}
	node, cluster, err := streamNode(ctx, source, stream)
	if err != nil {
		return nil, err
	}
	if block > 0 {
		owned, err := ownStreamConnection(node)
		if err != nil {
			return nil, err
		}
		stop, closeDone := stopStreamReaderOnCancel(ctx, owned)
		defer func() {
			// 当前读取与取消观察共享实际退出责任，原来源的命令连接保持可用。
			if stop() {
				_ = owned.Close()
			} else {
				<-closeDone
			}
		}()
		node = owned
	}
	return readStreamRecords(ctx, node, cluster, stream, cursor, count, block, group, consumer)
}

// stopStreamReaderOnCancel 业务作用：使等待已在阻塞的 Redis 读取可以通过关闭原独占连接被中断。
// 参数说明：
// - ctx：当前独占读取的所有者范围。
// - reader：只属于该次读取责任的客户端。
// 返回：取消观察的入口和物理关闭完成证据。仍需等待当前读写及回调实际结束。
func stopStreamReaderOnCancel(ctx context.Context, reader *redis.Client) (func() bool, <-chan struct{}) {
	closed := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(closed)
		_ = reader.Close()
	})
	return stop, closed
}

// readStreamRecords 业务作用：在已选实际连接上取得并完整校验一次单来源的普通 Stream 读取。
// 参数说明：
// - ctx：本次物理命令的范围。
// - node：已定位的原物理节点或独占连接池。
// - cluster：可选的原路径拓扑来源。
// - stream：唯一的实际 Stream。
// - cursor：读取下界或 Redis 协议标记。
// - count：本轮最大记录数。
// - block：Redis 阻塞等待期限。
// - group：非空时使用消费组领取。
// - consumer：原消费者名称。
// 返回：原有序记录和事件字段，异常整个批次都不交付给调用者。
func readStreamRecords(ctx context.Context, node redis.UniversalClient, cluster *redis.ClusterClient, stream, cursor string,
	count int, block time.Duration, group, consumer string) ([]StreamEntry, error) {
	return readStreamRecordsWith(ctx, node, cluster, stream, cursor, count, block, group, consumer, false)
}

// readStreamRecordsWith 业务作用：复用原生 Redis 单流读取，并根据领域协议验明整个批次的字段。
// 参数说明：
// - ctx：原阅读与网络预算。
// - node：负责本次物理读取的客户端。
// - cluster：可选独立后续拓扑刷新来源。
// - stream：唯一物理来源。
// - cursor：当前协议游标。
// - count：实际请求的最大记录数。
// - block：允许的 Redis 阻塞时间。
// - group：消费组读取的确切分组。
// - consumer：对应消费者。
// - proxy：启用 Proxy 对二进制字段的线协议。
// 返回：只有完整来源、数量与身份均核对成功才交付记录。
func readStreamRecordsWith(ctx context.Context, node redis.UniversalClient, cluster *redis.ClusterClient, stream, cursor string,
	count int, block time.Duration, group, consumer string, proxy bool) ([]StreamEntry, error) {
	if err := ctx.Err(); err != nil {
		return nil, &NedisError{
			Kind:    KindNotExecuted,
			Msg:     "Stream 读取未发送",
			Wrapped: err,
		}
	}
	args := []any{"XREAD"}
	if group != "" {
		args = []any{"XREADGROUP", "GROUP", group, consumer}
	}
	args = append(args, "COUNT", count)
	if block > 0 {
		args = append(args, "BLOCK", block.Milliseconds())
	}
	args = append(args, "STREAMS", stream, cursor)

	// 直接读取 RESP 层的来源及字段对，避免通用 map 解码覆盖重复字段或重复来源。
	raw, wireErr := streamRawReply(ctx, node, args)
	if wireErr != nil {
		refreshStreamRoute(ctx, cluster, wireErr)
		if group != "" {
			return nil, streamReplyFailure(wireErr, "Stream 领取缺少原回执")
		}
		return nil, wireErr
	}
	history := group != "" && cursor != ">"
	var rows []StreamEntry
	var err error
	if proxy {
		rows, err = parseStreamReadFields(raw, stream, cursor, count, history, true)
	} else {
		rows, err = parseStreamRead(raw, stream, cursor, count, history)
	}
	refreshStreamRoute(ctx, cluster, err)
	return rows, err
}

// streamRawReply 业务作用：只派发一次领域读取并保留完整、未折叠的原 RESP 字节。
// 参数说明：
// - ctx：一次读取的原期限。
// - node：真实选定的 Redis 节点或独占连接池。
// - args：完整原命令和所有参数。
// 返回：原始协议回执；发送结果未知时不重试，不把部分字节作为有效响应。
func streamRawReply(ctx context.Context, node redis.UniversalClient, args []any) ([]byte, error) {
	var raw bytes.Buffer
	cmd := redis.NewRawWriteToCmd(ctx, &raw, args...)
	if err := node.Process(ctx, cmd); err != nil {
		return nil, err
	}
	return raw.Bytes(), nil
}

// streamNode 业务作用：用原 Stream key 选到确切物理节点，保留后续独立拓扑刷新权。
// 参数说明：
// - ctx：共同选址和命令预算。
// - source：调用方实际拥有的 Redis 来源。
// - stream：本次操作负责选址的物理键。
// 返回：节点及可选 Cluster 路由。取消、来源无效或选址失败均发生在业务命令发送前。
func streamNode(ctx context.Context, source redis.UniversalClient, stream string) (redis.UniversalClient, *redis.ClusterClient, error) {
	if ctx == nil || source == nil {
		return nil, nil, newErr(KindConfig, "Redis Stream 来源或调用范围无效")
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, &NedisError{
			Kind:    KindNotExecuted,
			Msg:     "Stream 命令未发送",
			Wrapped: err,
		}
	}
	switch client := source.(type) {
	case *redis.ClusterClient:
		if client == nil {
			return nil, nil, newErr(KindConfig, "Redis Stream Cluster 来源无效")
		}
		node, err := client.MasterForKey(ctx, stream)
		if err != nil {
			return nil, nil, &NedisError{
				Kind:    KindNotExecuted,
				Msg:     "Stream 命令未取得原主节点",
				Wrapped: err,
			}
		}
		return node, client, nil
	case *redis.Client:
		if client == nil || client.Options() == nil {
			return nil, nil, newErr(KindConfig, "Redis Stream 来源无效")
		}
	}
	return source, nil, nil
}

// ownStreamConnection 业务作用：为阻塞命令复制原已选节点的实际连接选项，避免占用直接业务的原连接池。
// 参数说明：
// - source：原单节点或 Cluster 实际选定的物理客户端。
// 返回：仅供单读取责任使用的独立 SDK，保持同来源及认证。调用方必须关闭原独占实例。
func ownStreamConnection(source redis.UniversalClient) (*redis.Client, error) {
	node, ok := source.(*redis.Client)
	if !ok || node == nil || node.Options() == nil {
		return nil, newErr(KindConfig, "阻塞 Stream 读取需要实际物理节点来源")
	}
	options := *node.Options()
	options.MaxRetries = -1
	options.MinIdleConns = 0
	options.PoolSize = 1
	options.DialerRetries = 1
	options.ContextTimeoutEnabled = true
	options.MaintNotificationsConfig = &maintnotifications.Config{Mode: maintnotifications.ModeDisabled}
	return redis.NewClient(&options), nil
}

// refreshStreamRoute 业务作用：使用原服务器的明确重定向证据刷新后续独立命令的路由。
// 参数说明：
// - ctx：可用来更新后续路由的范围。
// - cluster：原节点拓扑来源，单节点可为空。
// - err：原命令的回执错误，可为空。
// 返回：无。只通知原拓扑来源，不重发导致错误的命令。
func refreshStreamRoute(ctx context.Context, cluster *redis.ClusterClient, err error) {
	if cluster != nil && (redis.HasErrorPrefix(err, "MOVED ") || redis.HasErrorPrefix(err, "ASK ")) {
		// 保留原动作的明确拒绝，只让后续独立请求重新选址。
		cluster.ReloadState(ctx)
	}
}

// streamReplyFailure 业务作用：保存明确 Redis 拒绝或命令副作用未知的原证据。
// 参数说明：
// - err：无法取得命令正常结果的原错误。
// - message：适合向上游公开的固定操作说明。
// 返回：明确 Redis 拒绝保持原样，连接异常标为结果未知。
func streamReplyFailure(err error, message string) error {
	var server redis.Error
	if errors.As(err, &server) {
		return err
	}
	return &NedisError{
		Kind:    KindExecutionUnknown,
		Msg:     message,
		Wrapped: err,
	}
}
