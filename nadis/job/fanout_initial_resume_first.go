package job

import (
	"encoding/base64"
	"strconv"
	"strings"
)

// restoreFirstFanoutDeliveryProof 业务作用：在空首投前缀重建原普通根完整证明，使接续与原发布者写入同一证明。
// 参数说明：
// - k：原布局的普通槽键派生入口。
// - root：同一布局已完整提交且尚未发布的原根。
// - bucket：已配对的原冻结快照、桶提交和重新核对的普通槽材料。
// - begin：从持久提交复算原分片计划时恢复的原开始描述。
// 返回：原规范证明和等待描述；原准备或等待摘要无法精确复算时拒绝，不授予当前状态写入资格。
func (s *runtimeProfileState) restoreFirstFanoutDeliveryProof(k *Keyspace, root FanoutRootRecordDescription, bucket *initialDeliveryBucket,
	begin FanoutBeginRequestDescription,
) (fanoutDeliveryRootProof, FanoutRootWaitingRequestDescription, error) {
	var proof fanoutDeliveryRootProof
	d := bucket.description
	origin := d.Targets[0].OriginExecutorID
	waiting, err := s.describeFanoutRootWaiting(begin, origin, bucket.rootFence, d.ShardPlanDigest, bucket.commitDigest, d.CommittedAt, d.CommitEventID)
	if err != nil || waiting.WaitDeadlineAt != d.WaitDeadlineAt {
		return proof, waiting, ErrFanoutInitialDeliveryRecord
	}
	indexes, indexErr := k.Shard(root.RootScheduleShard)
	definition, definitionErr := k.Job(root.RootScheduleShard, root.RootJobName)
	if indexErr != nil || definitionErr != nil {
		return proof, waiting, ErrFanoutInitialDeliveryInput
	}
	// 只有原准备与原等待摘要同时配对才恢复写入材料，当前定义的并发模式或新 Worker 不能替换原尝试。
	args := s.fanoutRootWaitingArguments(waiting, bucket.prepare)
	if (bucket.waitIntent != "" && args[11] != bucket.waitIntent) || s.fanoutBeginIntent(begin, bucket.prepare) != bucket.beginDigest {
		return proof, waiting, ErrFanoutInitialDeliveryRecord
	}
	prepared, err := s.restoreFanoutInitialPrepareArguments(begin, waiting, bucket)
	if err != nil {
		return proof, waiting, err
	}
	proof = fanoutDeliveryRootProof{
		Config:             s.description.Config,
		LayoutFingerprint:  s.layout.description.Fingerprint,
		RuntimeFingerprint: s.description.Fingerprint,
		RootScheduleShard:  root.RootScheduleShard,
	}
	copy(proof.Keys[:6], waiting.Keys[:])
	proof.Keys[6], proof.Keys[7], proof.Keys[8] = definition.Definition, indexes.Fences, indexes.Leases
	copy(proof.Arguments[:18], args[:])
	copy(proof.Arguments[18:36], prepared[:])
	proof.Arguments[36] = strconv.FormatInt(s.description.Config.ClockDriftAllowanceMillis, 10)
	encoded, digest, err := encodeFanoutDeliveryRootProof(proof)
	if err != nil {
		return proof, waiting, err
	}
	metadata := [8]string{
		encoded,
		digest,
		root.RootJobName,
		strconv.FormatUint(uint64(root.RootScheduleShard), 10),
		strconv.FormatInt(int64(root.RootAttempt), 10),
		strconv.FormatInt(d.CommittedAt, 10),
		d.CommitEventID,
		"0",
	}
	if err := s.validateFanoutDeliveryProofCoordinates(proof, metadata, fanoutDeliveryProofCoordinates{
		rootRunID:        root.RootRunID,
		fanoutID:         root.FanoutID,
		snapshotID:       d.SnapshotID,
		originExecutorID: origin,
		qualifier:        root.SchedulerQualifier,
		shardTotal:       root.ShardTotal,
		seq:              -1,
	}); err != nil {
		return proof, waiting, ErrFanoutInitialDeliveryRecord
	}
	bucket.proof, bucket.proofDigest = encoded, digest
	return proof, waiting, nil
}

// restoreFanoutInitialPrepareArguments 业务作用：用普通 Run 冻结字段和原 SHA256 找回创建时的编码合同和并发模式。
// 参数说明：
// - begin：已核对的原创建坐标和目标快照合同。
// - waiting：原等待描述提供创建者和 fence。
// - bucket：与原普通等待配对的准备摘要、Run 字段和原快照。
// 返回：完整准备参数。原冻结字段改变、槽角色与原摘要不配对时拒绝。
func (s *runtimeProfileState) restoreFanoutInitialPrepareArguments(begin FanoutBeginRequestDescription, waiting FanoutRootWaitingRequestDescription,
	bucket *initialDeliveryBucket,
) ([18]string, error) {
	observed := bucket.preparation
	snapshotWire, err := base64.StdEncoding.Strict().DecodeString(bucket.snapshotWire)
	_, codecErr := ParseWireCodec(observed[4])
	if err != nil || codecErr != nil || !canonicalName(observed[0]) || len(observed[3]) > 1024 ||
		(observed[5] != "" && !canonicalRunID(observed[5])) {
		return [18]string{}, ErrFanoutInitialDeliveryRecord
	}
	view := FanoutRootPrepareRequestDescription{
		Namespace:              begin.Namespace,
		TargetWorkerName:       begin.WorkerName,
		TargetContractRevision: begin.ContractRevision,
		TargetSchemaID:         begin.SchemaID,
		Arguments: [7]string{
			begin.RootRunID,
			waiting.ExecutorID,
			strconv.FormatInt(waiting.AttemptToken, 10),
			begin.FanoutID,
			begin.SnapshotID,
			strconv.FormatInt(int64(begin.ShardTotal), 10),
			strconv.FormatInt(begin.CreateTimeoutMillis, 10),
		},
	}
	args := [18]string{
		7:  strconv.FormatInt(int64(begin.RootAttempt), 10),
		8:  begin.RootJobName,
		9:  observed[0],
		10: begin.Qualifier,
		11: strconv.FormatInt(int64(s.layout.description.ProtocolVersion), 10),
		12: observed[1],
		13: observed[2],
		14: observed[3],
		17: bucket.prepare,
	}
	copy(args[:7], view.Arguments[:])
	roles := []string{"PARALLEL"}
	if observed[5] == begin.RootRunID {
		roles = []string{"SERIAL_QUEUE", "DISCARD_IF_RUNNING"}
	}
	// 老记录可能未保存原编码集合。只枚举协议有限的组合，且必须包含实际 Run 编码并匹配原摘要。
	wireJSON := string(snapshotWire)
	for mask := 1; mask < 1<<len(wireCodecNames); mask++ {
		var names []string
		for i, name := range wireCodecNames {
			if mask&(1<<i) != 0 {
				names = append(names, name)
			}
		}
		codecs := strings.Join(names, ",")
		if !strings.Contains(","+codecs+",", ","+observed[4]+",") {
			continue
		}
		args[15] = codecs
		for _, role := range roles {
			args[16] = role
			if s.fanoutRootPrepareDigest(view, args[7:17], begin.Arguments[8], wireJSON) == bucket.prepare {
				return args, nil
			}
		}
	}
	return [18]string{}, ErrFanoutInitialDeliveryRecord
}
