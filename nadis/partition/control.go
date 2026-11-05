package partition

import (
	"context"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// control.go —— 管理命令 control loop（对照 Rust runtime/control.rs control_loop/collect_cmd_entries/run_command）。
//
// 周期消费本节点持有分区的 command stream（admin group=nasa-park-admin，consumer=node_id）：
//   · 不经业务 ClaimState：Parked 分区的 Resume 命令照常被读取（修自锁）；
//   · 旧 owner 未 ACK 的命令经 XAUTOCLAIM 接管（Partition 持锁语义下 admin group 同样单 owner）；
//   · 执行序：runCommand（去重/deadline/动作/先写 result）→ XACK+XDEL 命令 entry。
//
// 命令解析为 raw Value，统一处理 **RESP2 Array/Set + RESP3 Map 双形态**（go-redis v9 默认 RESP3，
// XREADGROUP 顶层在 RESP3 下变 Map），见 collectCmdEntries。

// controlPageBudget XAUTOCLAIM 每轮每分区最多扫的页数（防长 PEL 饿死新命令；对照 Rust PAGE_BUDGET=4）。
const controlPageBudget = 4

// controlReadCount XREADGROUP/XAUTOCLAIM COUNT（对照 Rust 的 8）。
const controlReadCount = 8

// controlAutoClaimIdleMs XAUTOCLAIM 接管旧 owner 残留命令的 idle 阈值（对照 Rust 15s）。
const controlAutoClaimIdleMs = 15_000

// cmdEntry 一条命令 entry：(entry_id, op_id)。
type cmdEntry struct {
	entryID string
	opID    string
}

// controlLoop 业务作用: 轮询当前持有分区的持久管理命令，保持命令恢复与业务消费分离。
// 参数说明:
//   - ctx: 后台管理关闭信号。
//
// 返回: 关闭后结束并归还后台责任；未完成命令继续保留于其 Stream/PEL。
func (c *PollCoordinator) controlLoop(ctx context.Context) {
	defer c.bgWG.Done()
	// ensured：已建 admin group 的分区集合（NOGROUP 自愈时从中移除，下轮重建）。
	ensured := make(map[uint32]bool)
	tick := time.NewTicker(500 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return // 停机：未读命令留 stream 交新 owner。
		case <-tick.C:
		}
		owned := c.snapshotClaimed()
		for _, p := range owned {
			if ctx.Err() != nil {
				return
			}
			c.controlOnePartition(ctx, p, ensured)
		}
	}
}

// controlOnePartition 业务作用: 读取并接管一个分区的管理命令，在终态确认后清理输入责任。
// 参数说明:
//   - ctx: 本轮管理操作期限。
//   - p: 当前持有的分区。
//   - ensured: 已建立管理消费组的本地记录。
//
// 返回: 无返回值；建组或读取失败保留后续恢复机会，命令未取得终态时不清理其 PEL。
func (c *PollCoordinator) controlOnePartition(ctx context.Context, p uint32, ensured map[uint32]bool) {
	cstream := cmdStreamKey(c.layout, p)

	// 建 admin group（from 0：接管前已写入的命令也要消费；BUSYGROUP 幂等）。NOGROUP 自愈见下方读命令分支。
	if !ensured[p] {
		err := c.client.XGroupCreateMkStream(ctx, cstream, adminGroup, "0").Err()
		if err == nil || isBusyGroup(err) {
			ensured[p] = true
		} else {
			return // 建组失败（非 BUSYGROUP）：本轮跳过该分区，下轮重试。
		}
	}

	var entries []cmdEntry

	// ① 新命令（>）：XREADGROUP GROUP adminGroup node_id COUNT n STREAMS cstream >。
	freshVal, ferr := c.client.Do(ctx, "XREADGROUP", "GROUP", adminGroup, c.nodeID,
		"COUNT", controlReadCount, "STREAMS", cstream, ">").Result()
	if ferr != nil {
		// redis.Nil（NOBLOCK 无新消息）= 正常空轮；NOGROUP = admin group 被外部清理 → 从 ensured
		// 移除该分区下轮重建（否则缓存命中、永不重建，该分区管理命令永久读不到）。
		if ferr != redis.Nil {
			if isNoGroup(ferr) {
				delete(ensured, p)
			}
			// 其它错误：本轮跳过读新命令（继续走 XAUTOCLAIM 收旧残留）。
		}
	} else {
		collectCmdEntries(freshVal, &entries)
	}

	// ② 旧 owner 残留：XAUTOCLAIM idle 15s **cursor 分页**（每轮最多 controlPageBudget 页）。
	//    长 PEL 不再每轮只处理一页且每轮从 0 重扫；预算上限防饿死新命令。
	cursor := "0"
	for pages := 0; pages < controlPageBudget; pages++ {
		claimedVal, cerr := c.client.Do(ctx, "XAUTOCLAIM", cstream, adminGroup, c.nodeID,
			controlAutoClaimIdleMs, cursor, "COUNT", controlReadCount).Result()
		if cerr != nil {
			if isNoGroup(cerr) {
				delete(ensured, p) // NOGROUP 自愈，下轮重建 admin group。
			}
			break
		}
		// XAUTOCLAIM 返回 [next-cursor, entries(, deleted-ids)]。
		next, entriesVal, ok := splitAutoClaim(claimedVal)
		if !ok {
			break
		}
		if entriesVal != nil {
			collectAutoClaimEntries(entriesVal, &entries)
		}
		// 游标回 0 = 一轮扫完；达页预算 → 停（下轮 cursor 重 0 续扫剩余，已处理项已出 PEL）。
		if next == "0" || next == "0-0" {
			break
		}
		cursor = next
	}

	// ③ 逐条执行 → 终结才 XACK+XDEL。
	for _, e := range entries {
		if ctx.Err() != nil {
			return
		}
		// runCommand 返回是否可终结。基础设施错误（Redis/网络）保留 command PEL（不 ACK/XDEL），
		// 交下一轮或新 owner 重试，不把故障误当 Rejected 终态删除——保住 at-least-once。
		if !c.runCommand(ctx, p, e.opID) {
			continue
		}
		// 先 result（runCommand 内）后 XACK+XDEL（XACK/XDEL 幂等）。
		// XACK 失败 → 保留 PEL 下轮经 XAUTOCLAIM 重 finalize；XACK 成功但 XDEL 失败 → entry 永留
		// stream（待 auto-trim 兜底），告警留痕。
		if aerr := c.client.XAck(ctx, cstream, adminGroup, e.entryID).Err(); aerr != nil {
			continue // 不 XDEL：entry 仍 pending，下轮经 XAUTOCLAIM 重新收敛。
		}
		_ = c.client.XDel(ctx, cstream, e.entryID).Err() // XDEL 失败：entry 残留 stream 待 trim。
	}
}

// runCommand 业务作用: 用稳定操作身份与当前 owner 凭据推进一条管理命令。
// 参数说明:
//   - ctx: 本次命令推进期限。
//   - p: 命令所在分区。
//   - opID: 持久命令操作身份。
//
// 返回: 终态可清理输入时返回 true；失权或基础设施错误返回 false，通知始终绑定执行时的原始 holder。
func (c *PollCoordinator) runCommand(ctx context.Context, p uint32, opID string) bool {
	// 预读 result 决定动作（executeOne 内部还会做去重/deadline 的权威判定）。
	pre, qerr := queryCommand(ctx, c.client, c.layout, p, opID)
	if qerr != nil {
		return false // 查询失败（Redis/网络）：保留 PEL 下轮重试。
	}
	if pre == nil {
		return true // 无 result：孤儿 command（producer 违规），清理掉（留 PEL 无意义）。
	}
	action := pre.Action

	// owner-fenced：执行管理副作用前必须证明本节点仍是 p 的 owner（owner_ctx 缺=失锁/未持有）。
	// 用**命令稳定 op_id** 构造凭据——同 op_id 重试幂等续作、异 op_id 不接管在途转换。
	of, oerr := c.requireOwnerForOp(p, opID)
	if oerr != nil {
		return false // 非 owner：不执行副作用，保留 PEL 交新 owner（命令幂等）。
	}

	// 动作闭包：按 action 调 disposition 的对应 mutator。
	doAction := func() ([]string, error) {
		switch action {
		case CmdResume:
			return resume(ctx, c.client, c.layout, p, of)
		case CmdForce:
			return forceRepublish(ctx, c.client, c.layout, p, of)
		case CmdDrop:
			if derr := dropParked(ctx, c.client, c.layout, p, of); derr != nil {
				return nil, derr
			}
			return nil, nil
		case CmdDlq:
			return dlqFromParked(ctx, c.client, c.layout, p, of)
		default:
			return nil, errConfig("分区 %d 未知管理动作: %s", p, action)
		}
	}

	ack, eerr := executeOne(ctx, c.client, c.layout, p, opID, doAction, action)
	if eerr != nil {
		// executeOne 自身编排出错（写 result 失败等）：保留 PEL 重试。
		return false
	}
	switch ack {
	case cmdFinalize:
		// 终态已写；若动作成功（Succeeded）→ 通知 coordinator 解除 Parked（Parked→Recovering 收编）。
		if r, rerr := queryCommand(ctx, c.client, c.layout, p, opID); rerr == nil && r != nil && r.State == CmdSucceeded {
			c.notifyParkResolved(p, of.holder)
		}
		return true
	default:
		// cmdRetry：基础设施错误，保留 PEL 不 ACK。
		return false
	}
}

// ── 命令响应解析（RESP2 Array/Set + RESP3 Map 双形态）──

// collectCmdEntries 业务作用: 从 Redis 组读取响应提取管理命令身份。
// 参数说明:
//   - v: RESP2/RESP3 的组读取响应。
//   - out: 本轮已收集的命令列表。
//
// 返回: 无返回值；将可识别的命令追加到列表，未识别形态不产生可执行命令。
func collectCmdEntries(v interface{}, out *[]cmdEntry) {
	switch t := v.(type) {
	case nil:
		// 空轮：无 entry。
	case []interface{}:
		// RESP2：每个 stream 是 [key, entries]；取第 2 段 entries。
		for _, sv := range t {
			pair, ok := sv.([]interface{})
			if !ok || len(pair) < 2 {
				continue
			}
			collectStreamEntries(pair[1], out)
		}
	case map[interface{}]interface{}:
		// RESP3：{stream: entries}。
		for _, entriesV := range t {
			collectStreamEntries(entriesV, out)
		}
	}
}

// collectAutoClaimEntries 业务作用: 从接管响应的消息部分提取待恢复管理命令。
// 参数说明:
//   - entriesV: XAUTOCLAIM 消息列表。
//   - out: 本轮命令列表。
//
// 返回: 无返回值；与普通读取共用条目解析，不改变远端投递责任。
func collectAutoClaimEntries(entriesV interface{}, out *[]cmdEntry) {
	collectStreamEntries(entriesV, out)
}

// collectStreamEntries 业务作用: 识别单个 Stream 中携带操作身份的管理条目。
// 参数说明:
//   - entriesV: 消息条目响应。
//   - out: 可执行管理命令的接收列表。
//
// 返回: 无返回值；将可识别数组中携带 op 字段的条目标识追加到列表，不提供业务已执行的证明。
func collectStreamEntries(entriesV interface{}, out *[]cmdEntry) {
	entries, ok := entriesV.([]interface{})
	if !ok {
		return
	}
	for _, e := range entries {
		ep, ok := e.([]interface{})
		if !ok || len(ep) < 2 {
			continue
		}
		id := asString(ep[0])
		fields, ok := ep[1].([]interface{})
		if !ok {
			continue
		}
		// fields = [f1,v1,f2,v2,...]：取 op 字段的值。
		for i := 0; i+1 < len(fields); i += 2 {
			if asString(fields[i]) == "op" {
				*out = append(*out, cmdEntry{
					entryID: id,
					opID:    asString(fields[i+1]),
				})
			}
		}
	}
}

// splitAutoClaim 业务作用: 拆分孤立命令接管响应的游标与消息段。
// 参数说明:
//   - v: XAUTOCLAIM 原始响应。
//
// 返回: 结构有效时返回游标、消息段和 true；结构不足时返回 false，不能据此认定 PEL 已空。
func splitAutoClaim(v interface{}) (string, interface{}, bool) {
	parts, ok := v.([]interface{})
	if !ok || len(parts) < 2 {
		return "0", nil, false
	}
	return asString(parts[0]), parts[1], true
}

// isBusyGroup 业务作用: 识别管理消费组已存在的幂等建组结果。
// 参数说明:
//   - err: Redis 建组错误。
//
// 返回: 包含 BUSYGROUP 时返回 true；其它错误不能当作建组成功。
func isBusyGroup(err error) bool {
	return err != nil && strings.Contains(err.Error(), "BUSYGROUP")
}

// isNoGroup 业务作用: 识别管理消费组缺失以触发重新建组。
// 参数说明:
//   - err: Redis 组操作错误。
//
// 返回: 包含 NOGROUP 时返回 true；其它错误保留原分类。
func isNoGroup(err error) bool {
	return err != nil && strings.Contains(err.Error(), "NOGROUP")
}
