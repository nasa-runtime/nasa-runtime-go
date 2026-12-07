package job

import (
	"context"
	"encoding/hex"
	"strconv"
	"strings"
	"time"
)

const nativeTimeoutPublicationSuffix = ":timeout-publications"

// publishNativeTimeout 业务作用：凭已经提交的普通超时事实公布原桶结果，确定采用后逐条撤销普通槽的公布责任。
// 参数说明：
// - ctx：普通槽扫描与桶写共用的期限。
// - k：原布局的分片与桶坐标。
// - run：与永久缺席保护绑定的运行身份。
// - proof：原普通超时提交所使用的保护凭据。
// - budget：从普通时钟采样到桶内采样允许经过的毫秒数。
// - pending：发送边界的未决责任。
// 返回：桶已确认且原凭据已撤销时成功，未知结果保留可重复处理的持久责任。
func (s *runtimeProfileState) publishNativeTimeout(ctx context.Context, k *Keyspace, run RunRecordDescription,
	proof *nativeFanoutWaitingProof, budget int64, pending *error,
) error {
	shard, err := k.Shard(run.Shard)
	if err != nil {
		return err
	}
	member := nativeTimeoutMember(run, proof)
	if err := s.sealMissingNativeFanout(ctx, k, run, proof, budget, true, pending); err != nil {
		return err
	}
	// 桶已持久采用该次公布才确认出队，其他节点重复公布同一成员不会再次完成普通根。
	*pending = ErrFanoutRootWatchUnknown
	removed, err := s.layout.source.client.ZRem(ctx, shard.Waiting+nativeTimeoutPublicationSuffix, member).Result()
	if err != nil || removed < 0 || removed > 1 {
		return *pending
	}
	*pending = nil
	return nil
}

// replayNativeTimeouts 业务作用：兑现普通分片的待公布凭据，并用仍保留的普通 Run 和旧完成事件核验本页历史候选。
// 参数说明：
// - ctx：本轮普通分片与桶对账共用的期限。
// - due：已经过布局核对的同槽时钟和身份。
// - page：同槽取得的待公布凭据和完成流中的候选事件。
// 返回：全部已确认或首个拒绝，异常发送时关闭控制准入并保留原成员。
func (m *fanoutMonitorState) replayNativeTimeouts(ctx context.Context, due *RunDueDescription, page *nativeTimeoutScan) (err error) {
	s := m.profile.state
	k := &Keyspace{state: s.layout.keyspace}
	shard, err := k.Shard(due.Shard)
	if err != nil {
		return err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		return ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	var pending error
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			err = ErrFanoutRootWatchVerification
			if pending != nil {
				err = pending
			}
		}
		if fanoutMonitorUnsettled(err) {
			// 本轮可能已公布桶结果，保留同一责任供替代监视器采用。
			protectFanoutHandlerUnsettled(ctx, true)
			protectOrdinaryUnknown(ctx, err)
		}
	}()
	deadline, _ := ctx.Deadline()
	budget := time.Until(deadline).Milliseconds()
	err = s.readFanoutDeliveryMarkers(ctx)
	for _, member := range page.members {
		if err != nil {
			break
		}
		var run RunRecordDescription
		var proof *nativeFanoutWaitingProof
		run, proof, err = s.nativeTimeoutPublication(k, due, member)
		if err == nil {
			err = s.publishNativeTimeout(ctx, k, run, proof, budget, &pending)
		}
	}
	for i := 0; err == nil && i < len(page.events); i += 3 {
		err = s.recoverCompletedNativeTimeout(ctx, k, due, shard, page.events[i:i+3], budget, &pending)
	}
	completed = true
	return err
}

// nativeTimeoutPublication 业务作用：仅从本布局同槽的规范凭据重建公布请求，桶侧再次核对原摘要和首次保护时刻。
// 参数说明：
// - k：原普通分片与批次的派生入口。
// - due：同槽来源、命名空间与服务端时刻。
// - member：普通完成脚本写入的有界定位与保护摘要。
// 返回：原尝试与公布凭据，坐标冲突或字段越界时拒绝跨槽写入。
func (s *runtimeProfileState) nativeTimeoutPublication(k *Keyspace, due *RunDueDescription, member string) (RunRecordDescription, *nativeFanoutWaitingProof, error) {
	var run RunRecordDescription
	if len(member) > 512 {
		return run, nil, ErrFanoutInitialDeliveryRecord
	}
	checksum, payload, found := strings.Cut(member, "\n")
	if !found || checksum != nativeTimeoutChecksum(due.Qualifier, due.Namespace, due.Shard, payload) {
		return run, nil, ErrFanoutInitialDeliveryRecord
	}
	p := strings.Split(payload, "\n")
	if len(p) != 8 || !canonicalRunID(p[0]) || !canonicalName(p[1]) || !canonicalRunID(p[5]) || !snapshotDigestText(p[6]) {
		return run, nil, ErrFanoutInitialDeliveryRecord
	}
	shard, shardErr := k.ScheduleShard(p[1])
	attempt, attemptErr := fanoutDueNumber(p[2])
	fanout, idErr := FanoutID(p[0], attempt)
	total, totalErr := fanoutDueNumber(p[3])
	cutoff, dueErr := fanoutDueNumber(p[4])
	protected, protectedErr := fanoutDueNumber(p[7])
	if shardErr != nil || shard != due.Shard || attemptErr != nil || idErr != nil || totalErr != nil || total < 1 ||
		total > int64(s.description.Config.FanoutMaxMembers) || dueErr != nil || cutoff <= 0 ||
		protectedErr != nil || protected <= 0 {
		return run, nil, ErrFanoutInitialDeliveryRecord
	}
	run = RunRecordDescription{
		RunID:       p[0],
		JobName:     p[1],
		FanoutID:    fanout,
		RootAttempt: int32(attempt),
		SnapshotID:  p[5],
		Qualifier:   due.Qualifier,
		Namespace:   due.Namespace,
		Shard:       due.Shard,
	}
	return run, &nativeFanoutWaitingProof{
		shardTotal: total,
		ordinaryAt: due.RedisNow,
		due:        cutoff,
		protected:  protected,
		intent:     p[6],
	}, nil
}

// nativeTimeoutMember 业务作用：确定普通分片待公布凭据的精确成员，用于撤销已经完成的那一次公布。
// 参数说明：
// - run：原生普通根的批次定位。
// - proof：已在普通槽提交的尝试范围及永久保护摘要。
// 返回：与普通完成脚本逐字节相同的有界成员。
func nativeTimeoutMember(run RunRecordDescription, proof *nativeFanoutWaitingProof) string {
	payload := strings.Join([]string{run.RunID, run.JobName, strconv.FormatInt(int64(run.RootAttempt), 10),
		strconv.FormatInt(proof.shardTotal, 10), strconv.FormatInt(proof.due, 10), run.SnapshotID,
		proof.intent, strconv.FormatInt(proof.protected, 10)}, "\n")
	return nativeTimeoutChecksum(run.Qualifier, run.Namespace, run.Shard, payload) + "\n" + payload
}

// nativeTimeoutChecksum 业务作用：把公布凭据的所有字段绑定到同一普通分片，防止局部损坏或凭据串槽后改变原桶投影。
// 参数说明：
// - qualifier：原数据来源。
// - namespace：原调度命名空间。
// - shard：普通提交所在分片。
// - payload：固定顺序编码的全部公布坐标和原封桶证明。
// 返回：用于完整性校验的 SHA-256 文本，公布时仍须独立复验目标桶的永久保护。
func nativeTimeoutChecksum(qualifier, namespace string, shard uint32, payload string) string {
	digest := framedJobDigest(qualifier, namespace, strconv.FormatUint(uint64(shard), 10), payload)
	return hex.EncodeToString(digest[:])
}

type nativeTimeoutScan struct {
	limit   uint32
	cursor  string
	events  []string
	members []string
}

// read 业务作用：从同槽等待扫描提取有限公布凭据、页尾和旧事件，校验整页后交回普通索引回复。
// 参数说明：
// - raw：普通索引回复、公布凭据和本页末尾的事件 ID 及旧超时候选。
// 返回：完整的原普通索引回复；任一附带字段超界或缺失时拒绝整批。
func (p *nativeTimeoutScan) read(raw any) (any, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) != 3 {
		return nil, ErrRunDueScanRecord
	}
	members, ok := fields[1].([]any)
	if !ok || len(members) > int(p.limit) {
		return nil, ErrRunDueScanRecord
	}
	history, ok := fields[2].([]any)
	if !ok || len(history) < 1 || (len(history)-1)%3 != 0 || len(history) > 1+3*int(min(p.limit, 16)) {
		return nil, ErrRunDueScanRecord
	}
	cursor, ok := history[0].(string)
	if !ok || len(cursor) > 85 || (cursor == "" && len(history) > 1) {
		return nil, ErrFanoutInitialDeliveryRecord
	}
	if cursor != "" {
		position := strings.Split(cursor, "/")
		if len(position) != 3 || (position[0] != "F" && position[0] != "R") ||
			(position[1] != "" && !manualFireStreamID(position[1])) || (position[2] != "" && !manualFireStreamID(position[2])) {
			return nil, ErrFanoutInitialDeliveryRecord
		}
	}
	p.cursor = cursor
	for i := 1; i < len(history); i += 3 {
		id, idOK := history[i].(string)
		run, runOK := history[i+1].(string)
		intent, intentOK := history[i+2].(string)
		if !idOK || !manualFireStreamID(id) || !runOK || !canonicalRunID(run) || !intentOK || (intent != "NATIVE" && !snapshotDigestText(intent)) {
			return nil, ErrFanoutInitialDeliveryRecord
		}
		p.events = append(p.events, id, run, intent)
	}
	for _, value := range members {
		member, ok := value.(string)
		if !ok || len(member) > 512 {
			return nil, ErrFanoutInitialDeliveryRecord
		}
		p.members = append(p.members, member)
	}
	return fields[0], nil
}
