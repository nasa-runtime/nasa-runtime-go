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

// controlLoop 管理命令周期处理（对照 Rust control_loop）。ticker(500ms)；bgCtx 取消即退出。入 bgWG。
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

// controlOnePartition 处理单分区的 command stream：建组（幂等/NOGROUP 自愈）→ 读新命令(>) +
// XAUTOCLAIM 旧残留（分页）→ 逐条 runCommand → 可终结则先 result 后 XACK+XDEL。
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

// runCommand owner 执行一条命令（动作映射 + 成功后唤醒 coordinator；对照 Rust run_command）。
// 返回 true=可终结（ACK+XDEL command）；false=基础设施错误/非 owner，保留 PEL 重试。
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
			c.notifyParkResolved(p)
		}
		return true
	default:
		// cmdRetry：基础设施错误，保留 PEL 不 ACK。
		return false
	}
}

// ── 命令响应解析（RESP2 Array/Set + RESP3 Map 双形态）──

// collectCmdEntries 解析 XREADGROUP 响应抽取 (entry_id, op 字段)；对照 Rust collect_cmd_entries。
//   - RESP2 顶层：[[stream,[entries]],...]（部分形态 Set）；
//   - RESP3 顶层：{stream:[entries]}（Map，go-redis 解成 map[interface{}]interface{}）；
//   - NOBLOCK 无新消息：redis.Nil（已在调用方拦掉，这里 v=nil 也安全返回）。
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

// collectAutoClaimEntries 解析 XAUTOCLAIM 的 entries 段（与单 stream 的 entries 同形态：[[id,[f,v...]],...]）。
func collectAutoClaimEntries(entriesV interface{}, out *[]cmdEntry) {
	collectStreamEntries(entriesV, out)
}

// collectStreamEntries 从单 stream 的 entries 段抽取 (entry_id, op 字段)。entries/entry/fields 段
// 两协议均为 Array（go-redis 解成 []interface{}）。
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
				*out = append(*out, cmdEntry{entryID: id, opID: asString(fields[i+1])})
			}
		}
	}
}

// splitAutoClaim 拆 XAUTOCLAIM 响应 [next-cursor, entries(, deleted)]，返回 (next, entries 段, ok)。
func splitAutoClaim(v interface{}) (string, interface{}, bool) {
	parts, ok := v.([]interface{})
	if !ok || len(parts) < 2 {
		return "0", nil, false
	}
	return asString(parts[0]), parts[1], true
}

// isBusyGroup 判断是否 BUSYGROUP 错误（XGROUP CREATE 组已存在，幂等忽略）。
func isBusyGroup(err error) bool {
	return err != nil && strings.Contains(err.Error(), "BUSYGROUP")
}

// isNoGroup 判断是否 NOGROUP 错误（admin group 被外部清理，触发自愈重建）。
func isNoGroup(err error) bool {
	return err != nil && strings.Contains(err.Error(), "NOGROUP")
}
