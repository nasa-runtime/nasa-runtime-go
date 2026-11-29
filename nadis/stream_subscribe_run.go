package nadis

import (
	"context"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
)

// newStreamReader 业务作用：从原来源重新定位实际主节点，并创建一次独占读取责任。
// 参数说明：
// - ctx：本次重新选址的期限。
// - source：原订阅一直借用的 Redis 来源。
// - stream：本订阅的固定物理键。
// 返回：新独占客户端及可选原拓扑。创建后由调用方确认实际连接或关闭。
func newStreamReader(ctx context.Context, source redis.UniversalClient, stream string) (*redis.Client, *redis.ClusterClient, error) {
	node, cluster, err := streamNode(ctx, source, stream)
	if err != nil {
		return nil, nil, err
	}
	reader, err := ownStreamConnection(node)
	return reader, cluster, err
}

// prepareStreamReader 业务作用：确认独占连接，并在应用允许领取以前固定广播起点或真实建组。
// 参数说明：
// - ctx：实际连接与建立起点的共同期限。
// - reader：已选物理来源的独立客户端。
// - cluster：可选的后续拓扑刷新权。
// - stream：本次物理 Stream。
// - config：已校验的消费模式与起点。
// 返回：确定的广播游标或组的新消息标记；错误时不得开启消费和 ACK。
func prepareStreamReader(ctx context.Context, reader *redis.Client, cluster *redis.ClusterClient, stream string, config StreamSubscribeConfig) (string, error) {
	if err := reader.Ping(ctx).Err(); err != nil {
		return "", err
	}
	if config.Group != "" {
		offset := "$"
		if config.GroupStart == StreamGroupHistory {
			offset = "0-0"
		}
		if err := ensureStreamGroup(ctx, reader, cluster, stream, config.Group, offset); err != nil {
			return "", err
		}
		return ">", nil
	}
	switch config.BroadcastStart {
	case StreamStartBeginning:
		return "0-0", nil
	case StreamStartAfter:
		return config.AfterID, nil
	default:
		return prepareStreamTail(ctx, reader, cluster, stream)
	}
}

// ensureStreamGroup 业务作用：在实际主节点建立缺失的 Stream 组，保留任何已有组的全部消费进度。
// 参数说明：
// - ctx：实际发送与准备的共同期限。
// - node：已经选定的真实 Redis 节点。
// - cluster：可选原拓扑，仅用于刷新后续路由。
// - stream：实际 Stream 键。
// - group：要创建或确认存在的消费者组。
// - offset：仅用于首次建组的起点。
// 返回：只接受原 OK 或明确 BUSYGROUP。执行或确认异常不产生消费许可。
func ensureStreamGroup(ctx context.Context, node redis.UniversalClient, cluster *redis.ClusterClient, stream, group, offset string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// 建组只在实际准备阶段发出。BUSYGROUP 保留现有组的位点、消费者和 PEL。
	cmd := redis.NewCmd(ctx, "XGROUP", "CREATE", stream, group, offset, "MKSTREAM")
	if err := node.Process(ctx, redisCommandOnce{Cmd: cmd}); err != nil {
		if redis.HasErrorPrefix(err, "BUSYGROUP ") {
			return nil
		}
		refreshStreamRoute(ctx, cluster, err)
		return streamReplyFailure(err, "Stream 建组缺少原回执")
	}
	if reply, _ := cmd.Result(); reply != "OK" {
		return newErr(KindCodec, "Stream 建组回复缺少 OK")
	}
	return nil
}

// prepareStreamTail 业务作用：在准备期用具体 Redis ID 锚定 Now，避免后续每轮重新求尾部而遗漏中间事件。
// 参数说明：
// - ctx：只读取一条尾部记录的准备预算。
// - reader：已经确认连接的原物理客户端。
// - cluster：可选原 Cluster 拓扑。
// - stream：本次作用的单一 Stream。
// 返回：空流为 0-0，合法尾部为真实 ID，错误回执不作为空流证据。
func prepareStreamTail(ctx context.Context, reader *redis.Client, cluster *redis.ClusterClient, stream string) (string, error) {
	cmd := redis.NewCmd(ctx, "XREVRANGE", stream, "+", "-", "COUNT", 1)
	if err := reader.Process(ctx, redisCommandOnce{Cmd: cmd}); err != nil {
		refreshStreamRoute(ctx, cluster, err)
		return "", err
	}
	value, _ := cmd.Result()
	rows, ok := value.([]any)
	if !ok || len(rows) > 1 {
		return "", newErr(KindCodec, "Stream 尾部需要最多一条完整记录")
	}
	if len(rows) == 0 {
		return "0-0", nil
	}
	row, ok := rows[0].([]any)
	if !ok || len(row) != 2 {
		return "", newErr(KindCodec, "Stream 尾部记录格式无效")
	}
	id, text := row[0].(string)
	millis, sequence, identity := streamIDParts(id)
	fields, structure := row[1].([]any)
	if !text || !identity || millis == 0 && sequence == 0 || !structure || len(fields) == 0 || len(fields)%2 != 0 {
		return "", newErr(KindCodec, "Stream 尾部身份或字段结构无效")
	}
	for _, field := range fields {
		if _, valid := field.(string); !valid {
			return "", newErr(KindCodec, "Stream 尾部字段格式无效")
		}
	}
	return id, nil
}

// run 业务作用：拥有原后台读取、重连、业务处理及真正退出，保持首次准备过的广播游标。
// 参数说明：
// - ctx：订阅的永久停止范围。
// - reader：启动准备已确认的首个独占客户端。
// - cluster：准备期获得的原拓扑来源。
// - cursor：原具体广播位置或消费组的新消息游标。
// 返回：实际连接与业务退出后发布工整停止或异常终态。
func (s *StreamSubscription) run(ctx context.Context, reader *redis.Client, cluster *redis.ClusterClient, cursor string) {
	terminal := StreamTaskFailed
	defer func() {
		_ = recover()
		// 未用到的准备连接必须实际关闭，不能因激活从未到来而留在原宿主。
		s.BeginShutdown()
		if reader != nil {
			_ = reader.Close()
		}
		s.mu.Lock()
		s.progress.State = terminal
		close(s.done)
		s.mu.Unlock()
	}()
	if !s.activate(ctx) {
		terminal = StreamTaskStopped
		return
	}
	first := true
	for ctx.Err() == nil {
		if reader == nil {
			if !waitStreamIdle(ctx, s.config.IdleSleep) {
				break
			}
			// 重连借用同一源和当前主节点，广播起点不会重置为最新位置。
			var err error
			reader, cluster, err = newStreamReader(ctx, s.source, s.stream)
			if err != nil {
				s.recordReadFailure()
				continue
			}
		}
		err := s.consumeStreamReader(ctx, reader, cluster, &cursor, !first)
		reader = nil
		first = false
		if err != nil && ctx.Err() == nil {
			s.recordReadFailure()
		}
	}
	terminal = StreamTaskStopped
}

// activate 业务作用：在原宿主开闸后赋予此准备任务领取权，停止优先于迟到许可。
// 参数说明：
// - ctx：原订阅的永久取消范围。
// 返回：已受理消费激活时为 true，启用以后原任务才可开始阻塞读取。
func (s *StreamSubscription) activate(ctx context.Context) bool {
	if s.ready != nil {
		select {
		case <-ctx.Done():
			return false
		case <-s.ready:
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// 受管宿主只开放共享内存许可，取消状态在同一任务锁内复验后才允许领取。
	if s.progress.Closing || ctx.Err() != nil {
		return false
	}
	s.progress.Activated = true
	return true
}

// consumeStreamReader 业务作用：在单个已选来源读取和处理有序批次，停止时实际收回该连接。
// 参数说明：
// - ctx：整个订阅的停止范围。
// - reader：这一轮独占读取和确认的实际客户端。
// - cluster：可选的原拓扑来源。
// - cursor：读取后可推进的排他游标，组模式保持 >。
// - reconnect：新连接需要先取得真实握手证据。
// 返回：正常停止为 nil；物理读取或不可恢复回复失败时由外层继续连接同一来源。
func (s *StreamSubscription) consumeStreamReader(ctx context.Context, reader *redis.Client,
	cluster *redis.ClusterClient, cursor *string, reconnect bool) error {
	stop, closed := stopStreamReaderOnCancel(ctx, reader)
	defer func() {
		if stop() {
			_ = reader.Close()
		} else {
			<-closed
		}
	}()
	if reconnect {
		if err := reader.Ping(ctx).Err(); err != nil {
			return err
		}
		s.mu.Lock()
		s.progress.Reconnected++
		s.mu.Unlock()
	}
	block := s.config.Block
	if deadline := reader.Options().ReadTimeout; deadline > 0 && block >= deadline {
		// 为收到真实回复预留 I/O 时间，避免每轮达到连接期限而被迫换线。
		block = max(time.Millisecond, (deadline / 2).Truncate(time.Millisecond))
	}
	for ctx.Err() == nil {
		entries, err := readStreamRecords(ctx, reader, cluster, s.stream, *cursor,
			s.config.BatchSize, block, s.config.Group, s.config.Consumer)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			var failure *NedisError
			if !errors.As(err, &failure) || failure.Kind != KindCodec {
				return err
			}
			// 异常回执的整批都没有消费权，保持游标，退避后仍用有效连接复验。
			s.recordReadFailure()
			if !waitStreamIdle(ctx, s.config.IdleSleep) {
				return nil
			}
			continue
		}
		if len(entries) == 0 && block == 0 {
			if !waitStreamIdle(ctx, s.config.IdleSleep) {
				return nil
			}
			continue
		}
		s.mu.Lock()
		s.progress.Fetched += uint64(len(entries))
		s.mu.Unlock()

		for _, entry := range entries {
			if !s.consumeStreamEntry(ctx, reader, cluster, cursor, entry) {
				return nil
			}
		}
	}
	return nil
}

// consumeStreamEntry 业务作用：按物理字段次序执行业务，完成后推进广播或按组策略确认原条目。
// 参数说明：
// - ctx：实际订阅和业务取消范围。
// - reader：已经取得条目的同一来源。
// - cluster：可选 Redis Cluster 拓扑。
// - cursor：广播确认处理后更新的排他位置。
// - entry：完整校验后取得的一条记录。
// 返回：已经裁决的条目为 true，停机或失去回调准入时保留未完成责任并返回 false。
func (s *StreamSubscription) consumeStreamEntry(ctx context.Context, reader *redis.Client, cluster *redis.ClusterClient,
	cursor *string, entry StreamEntry) bool {
	allOK := true
	for _, field := range entry.Fields {
		handler := s.handlers[field.Event]
		if handler == nil {
			continue
		}
		started, succeeded := s.dispatchStreamEvent(ctx, handler, StreamEvent{
			Stream: entry.Stream,
			ID:     entry.ID,
			Event:  field.Event,
			Raw:    field.Raw,
		})
		if !started {
			return false
		}
		allOK = allOK && succeeded
	}
	if ctx.Err() != nil {
		// 取消已经中断处理时不开放新 ACK，远端领取保留在原消费组。
		return false
	}
	var count uint64
	var err error
	if s.config.Group == "" {
		*cursor = entry.ID
	} else if s.config.AckPolicy != StreamAckOnSuccess || allOK {
		// 只有完成了同条字段的处理尝试才进入确认；失败的 OnSuccess 条目交给外部 PEL 恢复。
		count, err = ackStreamOnNode(ctx, reader, cluster, []any{"XACK", s.stream, s.config.Group, entry.ID})
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil {
		s.progress.AckFailures++
	}
	s.progress.Acknowledged += count
	if s.progress.Closing {
		return false
	}
	s.progress.Completed++
	s.progress.Cursor = *cursor
	return true
}

// recordReadFailure 业务作用：保留失败的读取或重连尝试，供准备与运行证据区分。
// 参数说明：无。
// 返回：本地计数更新，不推进游标或修改远端 PEL。
func (s *StreamSubscription) recordReadFailure() {
	s.mu.Lock()
	s.progress.ReadFailures++
	s.mu.Unlock()
}

// waitStreamIdle 业务作用：在消息为空或读取失败后退避，并允许停止解除等待。
// 参数说明：
// - ctx：订阅永久停止范围。
// - interval：固定的轮询或重连等待。
// 返回：期限到达且原任务仍可工作时为 true。
func waitStreamIdle(ctx context.Context, interval time.Duration) bool {
	timer := time.NewTimer(interval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return ctx.Err() == nil
	}
}
