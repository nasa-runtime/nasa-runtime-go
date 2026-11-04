package partition

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"nasa/nadis"
)

// command.go —— 管理命令 outbox / per-operation result key（对照 Rust partition/command.rs）。
//
// 解决的问题：管理请求（resume/drop/force/dlq）可能落到任意节点，而处置必须由当前 owner 执行
// （fenced）——非 owner 把命令写进【定向】command stream（每分区一条），owner 消费执行。
// outbox 异步，调用方靠持久化 result 查询结果（at-least-once + result 去重）。
//
// 协议顺序：① producer SET NX 建 Pending result（含 digest）→ XADD command；
//   ② owner 读命令 → result 置 Executing → 校验 deadline（Redis TIME 基准）→ 执行动作；
//   ③ 先写稳定 result 再 owner-fenced XACK+XDEL；④ deadline/非法同样先写 Rejected 再 ACK。

// adminGroup 管理命令的 admin consumer group（全节点共用；consumer = 当前 owner node_id）。
const adminGroup = "nasa-park-admin"

// cmdStreamKey command stream key（定向：每分区一条）。
func cmdStreamKey(l KeyLayout, p uint32) string { return l.Prefix + ":park-cmd:" + itoa(uint64(p)) }

// cmdResultKey result key（per-operation 持久结果）。
func cmdResultKey(l KeyLayout, p uint32, opID string) string {
	return l.Prefix + ":park-cmd-result:" + itoa(uint64(p)) + ":" + opID
}

// CmdAction 管理动作（对照 Rust CmdAction）。
type CmdAction string

const (
	// CmdResume 重投 Park 消息回源 stream。
	CmdResume CmdAction = "Resume"
	// CmdDrop 放弃 Park 消息。
	CmdDrop CmdAction = "Drop"
	// CmdForce ResumeIndeterminate 推进（显式接受重复风险）。
	CmdForce CmdAction = "Force"
	// CmdDlq 把 Park 消息发布到 DLQ stream。
	CmdDlq CmdAction = "Dlq"
)

// CmdState result 状态机。
type CmdState string

const (
	// CmdPending 已建 result，尚未执行。
	CmdPending CmdState = "Pending"
	// CmdExecuting 执行中（中断重入续作）。
	CmdExecuting CmdState = "Executing"
	// CmdSucceeded 成功终态。
	CmdSucceeded CmdState = "Succeeded"
	// CmdRejected 拒绝终态。
	CmdRejected CmdState = "Rejected"
)

// CmdResult 持久化 result（JSON 存于 result key）。
type CmdResult struct {
	State  CmdState  `json:"state"`
	Action CmdAction `json:"action"`
	Digest string    `json:"digest"`
	// CreatedAt 创建时刻（Redis TIME 毫秒；deadline 判定基准）。
	CreatedAt uint64 `json:"created_at"`
	// TimeoutMs 超时窗口 ms（producer 传相对值）。
	TimeoutMs uint64 `json:"timeout_ms"`
	// Detail 终态信息：Succeeded 的 new_ids / Rejected 的原因。
	Detail string `json:"detail,omitempty"`
	// MarkerVersionBefore/After owner 执行前/后捕获的 disposition marker version（审计）。
	MarkerVersionBefore uint64 `json:"marker_version_before,omitempty"`
	MarkerVersionAfter  uint64 `json:"marker_version_after,omitempty"`
}

func (r CmdResult) isTerminal() bool { return r.State == CmdSucceeded || r.State == CmdRejected }

// digestOf 请求摘要（同 op_id 重复提交判重；必须纳入 timeout_ms 防吞新 timeout）。复用父包 CRC16。
func digestOf(action CmdAction, p uint32, timeoutMs uint64) string {
	s := string(action) + "|" + itoa(uint64(p)) + "|" + itoa(timeoutMs)
	h := nadis.CRC16([]byte(s))
	return fmtHex4(uint16(h))
}

// fmtHex4 4 位零填充小写十六进制（对照 Rust format!("{:04x}", crc16)）。
func fmtHex4(v uint16) string {
	const hexdigits = "0123456789abcdef"
	return string([]byte{
		hexdigits[(v>>12)&0xf], hexdigits[(v>>8)&0xf],
		hexdigits[(v>>4)&0xf], hexdigits[v&0xf],
	})
}

// submitCommand 提交管理命令（任意节点可调）。幂等：同 op_id 同 digest = 返回现有 result；
// 同 op_id 不同 digest = OperationIdConflict。对照 Rust command::submit。
func submitCommand(ctx context.Context, client redis.UniversalClient, l KeyLayout, p uint32, opID string, action CmdAction, timeoutMs uint64) (*CmdResult, error) {
	rkey := cmdResultKey(l, p, opID)
	digest := digestOf(action, p, timeoutMs)
	now, err := redisNowMs(ctx, client)
	if err != nil {
		return nil, err
	}
	fresh := CmdResult{State: CmdPending, Action: action, Digest: digest, CreatedAt: now, TimeoutMs: timeoutMs}
	payload, _ := json.Marshal(fresh)

	// ① SET NX 建 Pending（先 result 后 XADD）。
	created, serr := client.SetNX(ctx, rkey, payload, 0).Result()
	if serr != nil {
		return nil, wrapRedis(serr, "建 command result 失败")
	}
	if !created {
		// 已存在：digest 校验。
		existing, qerr := queryCommand(ctx, client, l, p, opID)
		if qerr != nil {
			return nil, qerr
		}
		if existing == nil {
			return nil, errConfig("result 消失(竞态)")
		}
		if existing.Digest != digest {
			return nil, errConfig("OperationIdConflict: op=%s 已绑定 %s，本次 %s", opID, existing.Action, action)
		}
		// 终态跳过重 XADD；非终态补投 entry（at-least-once）。
		if !existing.isTerminal() {
			if aerr := xaddCommand(ctx, client, l, p, opID); aerr != nil {
				return nil, aerr
			}
		}
		return existing, nil
	}

	// ② XADD command（entry 只携带 op_id）。
	if aerr := xaddCommand(ctx, client, l, p, opID); aerr != nil {
		return nil, aerr
	}
	return &fresh, nil
}

// xaddCommand 把 op_id 投进 command stream。
func xaddCommand(ctx context.Context, client redis.UniversalClient, l KeyLayout, p uint32, opID string) error {
	return client.XAdd(ctx, &redis.XAddArgs{
		Stream: cmdStreamKey(l, p),
		ID:     "*",
		Values: map[string]interface{}{"op": opID},
	}).Err()
}

// queryCommand 查询命令结果（producer 轮询；nil = 尚无记录）。
func queryCommand(ctx context.Context, client redis.UniversalClient, l KeyLayout, p uint32, opID string) (*CmdResult, error) {
	raw, err := getStr(ctx, client, cmdResultKey(l, p, opID))
	if err != nil {
		return nil, err
	}
	if raw == nil {
		return nil, nil
	}
	var r CmdResult
	if jerr := json.Unmarshal([]byte(*raw), &r); jerr != nil {
		return nil, errCodec("result 解析失败: %v", jerr)
	}
	return &r, nil
}

// putResult owner 端写 result（终态原子 SET ... EX 24h；非终态无 TTL 覆盖写）。
func putResult(ctx context.Context, client redis.UniversalClient, l KeyLayout, p uint32, opID string, r *CmdResult) error {
	rkey := cmdResultKey(l, p, opID)
	payload, _ := json.Marshal(r)
	if r.isTerminal() {
		return wrapNil(client.Set(ctx, rkey, payload, terminalTTL).Err(), "写终态 result 失败")
	}
	return wrapNil(client.Set(ctx, rkey, payload, 0).Err(), "写 result 失败")
}

// cmdAck 命令处置决策（对照 Rust CmdAck）。
type cmdAck int

const (
	// cmdFinalize 确定终态：调用方 ACK+XDEL command。
	cmdFinalize cmdAck = iota
	// cmdRetry 基础设施错误：保留 command PEL，下轮/新 owner 重试。
	cmdRetry
)

// executeOne owner 执行一条命令（control loop 调用）。返回 cmdFinalize 才允许 XACK+XDEL。
// doAction 闭包执行 disposition 动作；actionHint 用于 debug 交叉校验。对照 Rust command::execute_one。
func executeOne(ctx context.Context, client redis.UniversalClient, l KeyLayout, p uint32, opID string,
	doAction func() ([]string, error), actionHint CmdAction) (cmdAck, error) {

	// ① 读 result：缺失 = producer 违规 → 清理孤儿 command。
	r, err := queryCommand(ctx, client, l, p, opID)
	if err != nil {
		return cmdRetry, err
	}
	if r == nil {
		return cmdFinalize, nil
	}
	// ② 去重：已终态 → 只清理。
	if r.isTerminal() {
		return cmdFinalize, nil
	}
	// ③ deadline（只对 Pending 生效）。
	if r.State == CmdPending {
		now, nerr := redisNowMs(ctx, client)
		if nerr != nil {
			return cmdRetry, nerr
		}
		if saturatingSub(now, r.CreatedAt) > r.TimeoutMs {
			r.State = CmdRejected
			r.Detail = "DeadlineExceeded"
			if perr := putResult(ctx, client, l, p, opID, r); perr != nil {
				return cmdRetry, perr
			}
			return cmdFinalize, nil
		}
	}
	// ④ Executing（中断重入：动作幂等/单向直接重做）。执行前捕获 marker version。
	mvBefore, _ := markerVersion(ctx, client, l, p)
	r.MarkerVersionBefore = mvBefore
	r.State = CmdExecuting
	if perr := putResult(ctx, client, l, p, opID, r); perr != nil {
		return cmdRetry, perr
	}
	_ = actionHint // debug 交叉校验占位（release 无开销）

	// ⑤ 执行动作 → ⑥ 按错误性质分流。
	ids, aerr := doAction()
	if aerr == nil {
		r.State = CmdSucceeded
		r.Detail = strings.Join(ids, ",")
		mvAfter, _ := markerVersion(ctx, client, l, p)
		r.MarkerVersionAfter = mvAfter
		if perr := putResult(ctx, client, l, p, opID, r); perr != nil {
			return cmdRetry, perr
		}
		return cmdFinalize, nil
	}
	// OperationConflict：pre-side-effect 拒绝（窗口内留 PEL 候原 op 重提；超窗写 Rejected 停忙等）。
	if errors_Is(aerr, ErrOperationConflict) {
		now, nerr := redisNowMs(ctx, client)
		if nerr != nil {
			return cmdRetry, nerr
		}
		if saturatingSub(now, r.CreatedAt) > r.TimeoutMs {
			r.State = CmdRejected
			r.Detail = "OperationConflict(超 producer 窗口，需异 op takeover): " + aerr.Error()
			// after=before：本 op 未推进状态机，不可重读 marker version（防污染审计）。
			r.MarkerVersionAfter = r.MarkerVersionBefore
			if perr := putResult(ctx, client, l, p, opID, r); perr != nil {
				return cmdRetry, perr
			}
			return cmdFinalize, nil
		}
		return cmdRetry, nil
	}
	// 基础设施故障：result 留 Executing（已落盘），保留 command PEL 下轮重试。
	if isInfraRetryable(aerr) {
		return cmdRetry, nil
	}
	// 确定性业务拒绝 → 写 Rejected 终态。
	r.State = CmdRejected
	r.Detail = aerr.Error()
	mvAfter, _ := markerVersion(ctx, client, l, p)
	r.MarkerVersionAfter = mvAfter
	if perr := putResult(ctx, client, l, p, opID, r); perr != nil {
		return cmdRetry, perr
	}
	return cmdFinalize, nil
}

// saturatingSub a-b，下溢截 0。
func saturatingSub(a, b uint64) uint64 {
	if a < b {
		return 0
	}
	return a - b
}

// wrapNil 把可能的 redis err 包成 perr（nil → nil）。
func wrapNil(err error, msg string) error {
	if err == nil {
		return nil
	}
	return wrapRedis(err, "%s", msg)
}

// errors_Is 薄封装（避免 import errors 到本文件）。
func errors_Is(err, target error) bool { return errorsIs(err, target) }

var _ = time.Second
