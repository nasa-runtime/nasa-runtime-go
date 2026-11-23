package job

import (
	"context"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"strconv"
	"strings"
)

//go:embed lua/read_fanout_initial_resume.lua
var readFanoutInitialResumeScript string

type initialResumeMaterial struct {
	begin        FanoutBeginRequestDescription
	targets      []FanoutDeliveryTarget
	members      [][]string
	addMarkers   []string
	payloadBytes int64
	planDigest   string
}

// restoreInitialDeliveryProof 业务作用：从已经持久发布的原证明恢复唯一普通槽路由，与当前两槽窗口再次比对。
// 参数说明：
// - root：同一布局的原开放根和当前首投游标。
// - bucket：实际读取的原提交与完整发布前缀。
// 返回：原规范普通根证明或确定拒绝；仍须独立复验普通根当前等待。
func (s *runtimeProfileState) restoreInitialDeliveryProof(root FanoutRootRecordDescription, bucket *initialDeliveryBucket) (fanoutDeliveryRootProof, error) {
	var proof fanoutDeliveryRootProof
	if err := json.Unmarshal([]byte(bucket.proof), &proof); err != nil {
		return proof, ErrFanoutInitialDeliveryRecord
	}
	encoded, err := json.Marshal(proof)
	if err != nil || string(encoded) != bucket.proof {
		return proof, ErrFanoutInitialDeliveryRecord
	}
	d := bucket.description
	a := proof.Arguments
	metadata := [8]string{
		bucket.proof, bucket.proofDigest, root.RootJobName, strconv.FormatUint(uint64(root.RootScheduleShard), 10),
		strconv.FormatInt(int64(root.RootAttempt), 10), strconv.FormatInt(d.CommittedAt, 10), d.CommitEventID,
		strconv.FormatInt(int64(root.DeliveryCursor), 10),
	}
	if proof.RootScheduleShard != root.RootScheduleShard || a[11] != bucket.waitIntent || a[15] != bucket.commitDigest ||
		a[17] != strconv.FormatInt(d.CreateDeadlineAt, 10) || a[20] != strconv.FormatInt(bucket.rootFence, 10) ||
		a[35] != bucket.prepare || a[12] != strconv.FormatInt(d.WaitDeadlineAt, 10) {
		return proof, ErrFanoutInitialDeliveryRecord
	}
	if err := s.validateFanoutDeliveryProofCoordinates(proof, metadata, fanoutDeliveryProofCoordinates{
		rootRunID:        root.RootRunID,
		fanoutID:         root.FanoutID,
		snapshotID:       d.SnapshotID,
		originExecutorID: d.Targets[0].OriginExecutorID,
		qualifier:        root.SchedulerQualifier,
		shardTotal:       root.ShardTotal,
		seq:              int64(root.DeliveryCursor) - 1,
	}); err != nil {
		return proof, ErrFanoutInitialDeliveryRecord
	}
	return proof, nil
}

// readInitialResumeMaterial 业务作用：在已持有来源额度时读取原分片正文，并按原快照和全计划摘要重建首投材料。
// 参数说明：
// - ctx：恢复原计划与后继实际写入共用的剩余期限。
// - k：原布局的私有 Keyspace。
// - root：待投递且已完整提交的原根投影。
// - bucket：同一时刻已核对的原冻结快照、提交及可能已有的前缀证明。
// 返回：全部经过原摘要复算的材料或明确拒绝。只读期间原游标或证明变化即停止采用。
func (s *runtimeProfileState) readInitialResumeMaterial(ctx context.Context, k *Keyspace, root FanoutRootRecordDescription, bucket *initialDeliveryBucket) (*initialResumeMaterial, error) {
	key, err := k.FanoutRoot(root.FanoutID)
	if err != nil {
		return nil, err
	}
	keys := make([]string, 1, 1+int(root.ShardTotal))
	keys[0] = key
	for seq := range root.ShardTotal {
		shard, err := k.FanoutShard(root.FanoutID, int64(seq))
		if err != nil {
			return nil, err
		}
		keys = append(keys, shard)
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	cfg := s.description.Config
	maxEncoded := (int64(cfg.MaxParameterBytes) + 2) / 3 * 4
	args := []any{
		root.FanoutID, strconv.FormatInt(int64(root.DeliveryCursor), 10), strconv.FormatInt(int64(root.ShardTotal), 10),
		bucket.description.ShardPlanDigest, bucket.planIntent, bucket.proofDigest, bucket.description.Targets[0].OriginExecutorID,
		strconv.Itoa(MaxFanoutDeliveryPlanBytes), strconv.FormatInt(min(maxEncoded, MaxFanoutDeliveryPlanBytes), 10),
	}
	raw, err := s.layout.source.client.Eval(ctx, readFanoutInitialResumeScript, keys, args...).Result()
	if ctx.Err() != nil {
		return nil, ErrLayoutContext
	}
	if err != nil {
		return nil, ErrFanoutInitialDeliveryRead
	}
	return s.parseInitialResumeMaterial(k, root, bucket, raw)
}

// parseInitialResumeMaterial 业务作用：用原共同分片计划及原写入摘要约束全部持久正文，无缺项局部采用。
// 参数说明：
// - k：稳定分片、执行键及原根派生所用的原布局。
// - root：原调度身份与冻结的 Worker 合同。
// - bucket：原快照、提交与持久首投前缀。
// - raw：原槽返回的有界材料。
// 返回：完整已核对材料或确定拒绝；不重新分组或改变原目标。
func (s *runtimeProfileState) parseInitialResumeMaterial(k *Keyspace, root FanoutRootRecordDescription, bucket *initialDeliveryBucket, raw any) (*initialResumeMaterial, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 {
		return nil, ErrFanoutInitialDeliveryRecord
	}
	if len(fields) == 1 {
		return nil, initialDeliveryReadRejection(fields[0])
	}
	if len(fields) != 7 || fields[0] != "OK" {
		return nil, ErrFanoutInitialDeliveryRecord
	}
	cfg := s.description.Config
	batchSize := cfg.FanoutDeliveryBatchSize
	batchCount := (root.ShardTotal-1)/batchSize + 1
	create, createErr := fanoutDueNumber(fields[1])
	payloadBytes, payloadErr := fanoutDueNumber(fields[2])
	markers, markersOK := fields[5].([]any)
	payloads, payloadsOK := fields[6].([]any)
	if createErr != nil || create != cfg.FanoutCreateTimeoutMillis || payloadErr != nil ||
		payloadBytes > int64(cfg.FanoutMaxTotalParameterBytes) ||
		fields[3] != strconv.FormatInt(int64(batchSize), 10) || fields[4] != strconv.FormatInt(int64(batchCount), 10) ||
		!markersOK || len(markers) != int(batchCount) || !payloadsOK || len(payloads) != int(root.ShardTotal) {
		return nil, ErrFanoutInitialDeliveryRecord
	}
	begin, err := initialResumeBeginning(k, root, bucket, create)
	if err != nil {
		return nil, err
	}
	result, err := s.restoreInitialResumeShards(k, begin, bucket, payloads)
	if err != nil {
		return nil, err
	}
	if result.payloadBytes != payloadBytes {
		return nil, ErrFanoutInitialDeliveryRecord
	}
	addMarkers, err := s.verifyInitialResumeAddBatches(k, result, markers, batchSize)
	if err != nil {
		return nil, err
	}
	result.addMarkers = addMarkers
	return result, nil
}

// initialResumeBeginning 业务作用：重建原创建参数的精确持久顺序，用于复算原计划及同桶再复验。
// 参数说明：
// - k：当前运行声明的原布局。
// - root：当前开放根冻结的原身份与业务合同。
// - bucket：原开始及首投定位对应的不可变读取事实。
// - create：实际根记录中的原建立窗口毫秒数。
// 返回：无执行权限的原参数描述或坐标拒绝。
func initialResumeBeginning(k *Keyspace, root FanoutRootRecordDescription, bucket *initialDeliveryBucket, create int64) (FanoutBeginRequestDescription, error) {
	d := bucket.description
	key, keyErr := k.FanoutRoot(root.FanoutID)
	index, indexErr := k.Fanout(root.Bucket)
	codec, codecErr := root.WireCodec.WireName()
	policy, policyErr := root.FailurePolicy.WireName()
	if keyErr != nil || indexErr != nil || codecErr != nil || policyErr != nil {
		return FanoutBeginRequestDescription{}, ErrFanoutInitialDeliveryInput
	}
	return FanoutBeginRequestDescription{
		Qualifier:            root.SchedulerQualifier,
		Namespace:            root.Namespace,
		Bucket:               root.Bucket,
		RootScheduleShard:    root.RootScheduleShard,
		FanoutID:             root.FanoutID,
		RootRunID:            root.RootRunID,
		RootAttempt:          root.RootAttempt,
		RootJobName:          root.RootJobName,
		SnapshotID:           d.SnapshotID,
		WorkerName:           root.WorkerName,
		ContractRevision:     root.ContractRevision,
		SchemaID:             root.SchemaID,
		WireCodec:            root.WireCodec,
		ShardTotal:           root.ShardTotal,
		ReceiptTimeoutMillis: root.ReceiptTimeoutMillis,
		ReceiptMaxRetries:    root.ReceiptMaxRetries,
		FailurePolicy:        root.FailurePolicy,
		CreateTimeoutMillis:  create,
		PreparedDeadlineAt:   d.CreateDeadlineAt,
		Keys:                 [2]string{key, index.Roots},
		Arguments: [17]string{
			root.FanoutID, root.RootRunID, strconv.FormatInt(int64(root.RootAttempt), 10), d.SnapshotID, bucket.snapshotWire,
			root.WorkerName, strconv.FormatInt(root.ContractRevision, 10), root.SchemaID, codec,
			strconv.FormatInt(int64(root.ShardTotal), 10), strconv.FormatInt(root.ReceiptTimeoutMillis, 10),
			strconv.FormatInt(int64(root.ReceiptMaxRetries), 10), policy, strconv.FormatInt(create, 10), root.RootJobName,
			strconv.FormatUint(uint64(root.RootScheduleShard), 10), root.SchedulerQualifier,
		},
	}, nil
}

// restoreInitialResumeShards 业务作用：沿原冻结成员及顺序复算完整分片计划，保留后来改派分片的原始参数归属。
// 参数说明：
// - k：原物理分片身份派生入口。
// - begin：持久提交复原的原创建参数。
// - bucket：实际观察到的原 Worker 快照和普通根 fence。
// - payloads：已按原全部物理位置读取的有界正文。
// 返回：原 SHA256 完全匹配时的完整分片材料或确定拒绝。
func (s *runtimeProfileState) restoreInitialResumeShards(k *Keyspace, begin FanoutBeginRequestDescription, bucket *initialDeliveryBucket, payloads []any) (*initialResumeMaterial, error) {
	cfg := s.description.Config
	origin := bucket.description.Targets[0].OriginExecutorID
	parts := s.fanoutShardPlanDigestHeader(begin, origin, bucket.rootFence)
	out := &initialResumeMaterial{
		begin:   begin,
		targets: make([]FanoutDeliveryTarget, 0, len(payloads)),
		members: make([][]string, 0, len(payloads)),
	}
	for i, raw := range payloads {
		payload, ok := raw.(string)
		if !ok || len(payload)%4 != 0 || len(payload) > MaxFanoutDeliveryPlanBytes {
			return nil, ErrFanoutInitialDeliveryRecord
		}
		size := int64(len(payload) / 4 * 3)
		if strings.HasSuffix(payload, "==") {
			size -= 2
		} else if strings.HasSuffix(payload, "=") {
			size--
		}
		if size < 0 || size > int64(cfg.MaxParameterBytes) || out.payloadBytes > int64(cfg.FanoutMaxTotalParameterBytes)-size {
			return nil, ErrFanoutInitialDeliveryRecord
		}
		out.payloadBytes += size
		seq := int64(i)
		execution, exErr := k.ExecutionKey(begin.FanoutID, seq)
		shardRunID, runErr := ShardRunID(begin.FanoutID, seq)
		if exErr != nil || runErr != nil {
			return nil, ErrFanoutInitialDeliveryInput
		}
		member := bucket.snapshot.Members[i]
		text := strconv.FormatInt(seq, 10)
		target := FanoutDeliveryTarget{
			Seq:                     seq,
			ShardRunID:              shardRunID,
			ExecutionKey:            execution,
			TargetNodeIdentity:      member.NodeIdentity,
			TargetStartupID:         member.StartupID,
			TargetHeartbeatRevision: member.HeartbeatRevision,
			OriginExecutorID:        origin,
		}
		row := []string{
			text, begin.FanoutID, begin.RootRunID, begin.WorkerName, begin.Arguments[6], begin.SchemaID,
			begin.Arguments[8], begin.Arguments[9], text, execution, member.NodeIdentity, member.StartupID,
			strconv.FormatInt(member.HeartbeatRevision, 10), origin, payload,
		}
		out.targets = append(out.targets, target)
		out.members = append(out.members, row)
		parts = append(parts, row...)
	}
	digest := framedJobDigest(parts...)
	if hex.EncodeToString(digest[:]) != bucket.description.ShardPlanDigest {
		return nil, ErrFanoutInitialDeliveryRecord
	}
	out.planDigest = bucket.description.ShardPlanDigest
	return out, nil
}

// verifyInitialResumeAddBatches 业务作用：用原发布批次边界和同一计划摘要逐批核对创建账。
// 参数说明：
// - k：原槽物理分片键派生入口。
// - material：已经完整复算的原分片计划。
// - raw：按原批次顺序读取的持久创建摘要。
// - size：原冻结批量上限。
// 返回：与实际持久前缀一致的全部摘要或整体拒绝。
func (s *runtimeProfileState) verifyInitialResumeAddBatches(k *Keyspace, material *initialResumeMaterial, raw []any, size int32) ([]string, error) {
	begin := material.begin
	markers := make([]string, 0, len(raw))
	for index, value := range raw {
		start := int32(index) * size
		end := min(start+size, begin.ShardTotal)
		count := end - start
		keys := []string{begin.Keys[0]}
		args := []string{
			begin.SnapshotID, strconv.FormatInt(int64(count), 10), begin.Qualifier,
			strconv.FormatInt(int64(s.layout.description.ProtocolVersion), 10),
		}
		for seq := start; seq < end; seq++ {
			key, err := k.FanoutShard(begin.FanoutID, int64(seq))
			if err != nil {
				return nil, ErrFanoutInitialDeliveryInput
			}
			keys = append(keys, key)
			args = append(args, material.members[seq]...)
		}
		d := fanoutAddShardsBatchDigest(&fanoutAddShardsBatchState{
			description: FanoutAddShardsBatchDescription{
				Offset:     start,
				Count:      count,
				Keys:       keys,
				Arguments:  args,
				PlanDigest: material.planDigest,
			},
		})
		if value != d {
			return nil, ErrFanoutInitialDeliveryRecord
		}
		markers = append(markers, d)
	}
	return markers, nil
}
