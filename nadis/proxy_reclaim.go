package nadis

import (
	"time"

	"github.com/redis/go-redis/v9"
)

type proxyClaimPage struct {
	next    string
	rows    []StreamEntry
	deleted uint64
}

// reclaimPending 业务作用：按有限周期扫描共享组的实际闲置 PEL，保留服务器给出的连续游标。
// 参数说明：
// - consumer：该回收任务唯一拥有的 Redis 消费者身份。
// 返回：新认领准入关闭且当前真实轮次结束以后退出。
func (p *RunningProxy) reclaimPending(consumer string) {
	interval := min(10*time.Second, max(200*time.Millisecond, p.config.ReclaimMinIdle/2))
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	cursor := "0-0"
	for p.admitProxyRound() {
		if err := p.reclaimOnce(consumer, &cursor); err != nil {
			p.mu.Lock()
			p.progress.ReclaimErrors++
			p.mu.Unlock()
		}
		select {
		case <-p.closing:
			return
		case <-ticker.C:
		}
	}
}

// reclaimOnce 业务作用：完整验证本轮 Redis 闲置接管后推进扫描，并裁决各真实投递。
// 参数说明：
// - consumer：负责本次接管的唯一真实身份。
// - cursor：原扫描下界，只有通过整页复验才可更新。
// 返回：接管、解析、次数核对或处理错误；下游失败保留原 PEL。
func (p *RunningProxy) reclaimOnce(consumer string, cursor *string) error {
	node, cluster, err := streamNode(p.work, p.source, p.stream)
	if err != nil {
		return err
	}
	raw, err := streamRawReply(p.work, node, []any{
		"XAUTOCLAIM", p.stream, p.group, consumer, p.config.ReclaimMinIdle.Milliseconds(),
		*cursor, "COUNT", p.config.BatchSize,
	})
	if err != nil {
		refreshStreamRoute(p.work, cluster, err)
		return err
	}
	page, err := parseProxyClaim(raw, p.stream, *cursor, p.config.BatchSize)
	if err != nil {
		refreshStreamRoute(p.work, cluster, err)
		return err
	}
	// 有效游标是已实际扫描证据，随后业务失败的条目仍可在下轮回绕时恢复。
	*cursor = page.next
	p.mu.Lock()
	p.progress.ReclaimCursor = page.next
	p.progress.Deleted += page.deleted
	p.mu.Unlock()
	if len(page.rows) != 0 {
		return p.processDeliveries(node, cluster, page.rows, true)
	}
	return nil
}

// parseProxyClaim 业务作用：校验完整 XAUTOCLAIM 区间和条目来源，避免异常回复跳过未扫描 PEL。
// 参数说明：
// - raw：本次原完整 Redis 回执。
// - stream：实际已固定的物理流。
// - cursor：发送的连续扫描起点。
// - maxRows：实际命令的最大条数。
// 返回：连续游标、完整领取条目以及独立的已删除计数；错误不发布部分扫描进展。
func parseProxyClaim(raw []byte, stream, cursor string, maxRows int) (proxyClaimPage, error) {
	start, valid := parseStreamPosition(cursor)
	if !valid {
		return proxyClaimPage{}, newErr(KindConfig, "Proxy 回收扫描起点无效")
	}
	protocol := streamRESP{data: raw}
	header, received := protocol.header()
	if received && header.kind == '-' && len(header.value) != 0 && len(protocol.data) == 0 {
		return proxyClaimPage{}, streamServerError(string(header.value))
	}
	size, array := header.length('*')
	if !received || !array || (size != 2 && size != 3) {
		return proxyClaimPage{}, newErr(KindCodec, "Proxy 回收回执形状无效")
	}
	rawNext, bulk := protocol.nextField(true)
	nextText := string(rawNext)
	next, valid := parseStreamPosition(nextText)
	zero := streamPosition{}
	if !bulk || !valid || next != zero && !start.before(next) {
		return proxyClaimPage{}, newErr(KindCodec, "Proxy 回收游标没有推进")
	}
	rows, err := protocol.entries(streamEntryList{
		stream:         stream,
		count:          maxRows,
		proxy:          true,
		anonymousEmpty: size == 2,
	})
	if err != nil {
		return proxyClaimPage{}, err
	}
	seen := make(map[streamPosition]struct{}, len(rows))
	for _, row := range rows {
		position, _ := parseStreamPosition(row.ID)
		if position.before(start) || next != zero && !position.before(next) {
			return proxyClaimPage{}, newErr(KindCodec, "Proxy 领取身份超出本次扫描区间")
		}
		seen[position] = struct{}{}
	}
	var deleted uint64
	if size == 3 {
		head, present := protocol.header()
		count, array := head.length('*')
		if !present || !array || count > len(protocol.data)/3 {
			return proxyClaimPage{}, newErr(KindCodec, "Proxy 回收的删除清单形状无效")
		}
		previous := zero
		for range count {
			rawID, bulk := protocol.nextField(true)
			id, valid := parseStreamPosition(string(rawID))
			_, overlaps := seen[id]
			if !bulk || !valid || !previous.before(id) || id.before(start) ||
				next != zero && !id.before(next) || overlaps {
				return proxyClaimPage{}, newErr(KindCodec, "Proxy 回收的删除身份超出本次扫描区间")
			}
			previous = id
		}
		deleted = uint64(count)
	}
	if len(protocol.data) != 0 {
		return proxyClaimPage{}, newErr(KindCodec, "Proxy 回收回执存在额外内容")
	}
	return proxyClaimPage{
		next:    nextText,
		rows:    rows,
		deleted: deleted,
	}, nil
}

// pendingCounts 业务作用：在原节点精确查询本次领取身份的投递次数，用完整位置证据确定处置资格。
// 参数说明：
// - node：本轮已验证的实际 Redis 节点。
// - cluster：可选后续拓扑更新来源。
// - deliveries：本轮通过信封检查且需要计数的记录。
// 返回：存在的投递次数保留完整宽度。任何错误槽位拒绝整批计数，不授权猜测的毒消息处置。
func (p *RunningProxy) pendingCounts(node redis.UniversalClient, cluster *redis.ClusterClient, deliveries []proxyDelivery) (map[string]uint64, error) {
	if len(deliveries) == 0 {
		return nil, nil
	}
	if err := p.work.Err(); err != nil {
		return nil, err
	}
	pipe := node.Pipeline()
	commands := make([]*redis.Cmd, len(deliveries))
	for index, item := range deliveries {
		cmd := redis.NewCmd(p.work, "XPENDING", p.stream, p.group, item.entry.ID, item.entry.ID, 1)
		if err := pipe.Process(p.work, redisCommandOnce{Cmd: cmd}); err != nil {
			return nil, err
		}
		commands[index] = cmd
	}
	if results, err := pipe.Exec(p.work); err != nil || len(results) != len(commands) {
		refreshStreamRoute(p.work, cluster, err)
		if err != nil {
			return nil, err
		}
		return nil, newErr(KindCodec, "Proxy 投递次数回执数量无效")
	}
	counts := make(map[string]uint64, len(commands))
	for index, cmd := range commands {
		result, err := cmd.Result()
		if err != nil {
			return nil, err
		}
		id := deliveries[index].entry.ID
		count, exists, err := proxyPendingCount(result, id)
		if err != nil {
			return nil, err
		}
		if exists {
			counts[id] = count
		}
	}
	return counts, nil
}

// proxyPendingCount 业务作用：只接纳 XPENDING 对预期条目返回的完整身份、计时与投递次数。
// 参数说明：
// - value：实际单次精确 XPENDING 回复。
// - expected：本次查询指定的原消息 ID。
// 返回：完整的非负服务端次数与是否存在，空集合不提供丢弃权。
func proxyPendingCount(value any, expected string) (uint64, bool, error) {
	rows, ok := value.([]any)
	if ok && len(rows) == 0 {
		return 0, false, nil
	}
	if !ok || len(rows) != 1 {
		return 0, false, newErr(KindCodec, "Proxy 投递次数回执行数无效")
	}
	columns, ok := rows[0].([]any)
	if !ok || len(columns) != 4 {
		return 0, false, newErr(KindCodec, "Proxy 投递次数回执列数无效")
	}
	id, idOK := columns[0].(string)
	_, ownerOK := columns[1].(string)
	idle, idleOK := columns[2].(int64)
	count, countOK := columns[3].(int64)
	if !idOK || id != expected || !ownerOK || !idleOK || idle < 0 || !countOK || count < 0 {
		return 0, false, newErr(KindCodec, "Proxy 投递次数回执不能绑定原条目")
	}
	return uint64(count), true, nil
}
