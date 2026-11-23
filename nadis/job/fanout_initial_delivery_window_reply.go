package job

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"strconv"
	"time"
)

type initialDeliveryBucket struct {
	description  FanoutInitialDeliveryWindowDescription
	prepare      string
	commitDigest string
	beginDigest  string
	planIntent   string
	proof        string
	proofDigest  string
	priorBatches []fanoutDeliveryKnownBatch
	snapshot     ClusterSnapshotDescription
	snapshotWire string
	waitIntent   string
	rootFence    int64
	preparation  [6]string
}

// parseInitialDeliveryBucket 业务作用：复验原桶读出的唯一快照、提交佐证、已发前缀和下一段物理定位。
// 参数说明：
// - k：派生原身份和跨实现快照摘要的原 Keyspace。
// - root：已核对私有来源的原开放根投影。
// - raw：实际从原槽收到的完整回复。
// 返回：完整、有界的原桶观察，已完成时为空，回复结构或成员不成立时拒绝。
func (s *runtimeProfileState) parseInitialDeliveryBucket(k *Keyspace, root FanoutRootRecordDescription, raw any) (*initialDeliveryBucket, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 {
		return nil, ErrFanoutInitialDeliveryRecord
	}
	if len(fields) == 1 {
		if fields[0] == "COMPLETE" {
			if root.DeliveryCursor == root.ShardTotal {
				return nil, nil
			}
			return nil, ErrFanoutInitialDeliveryRecord
		}
		return nil, initialDeliveryReadRejection(fields[0])
	}
	if len(fields) != 16 || fields[0] != "OK" {
		return nil, ErrFanoutInitialDeliveryRecord
	}
	var times [3]int64
	for i := range times {
		value, err := fanoutDueNumber(fields[i+1])
		if err != nil || value <= 0 {
			return nil, ErrFanoutInitialDeliveryRecord
		}
		times[i] = value
	}
	bucketAt, committed, createDeadline := times[0], times[1], times[2]
	if committed > bucketAt || committed >= createDeadline || createDeadline != root.CreateDeadlineAt {
		return nil, ErrFanoutInitialDeliveryRecord
	}
	var material [9]string
	for i := range material {
		value, ok := fields[i+4].(string)
		if !ok {
			return nil, ErrFanoutInitialDeliveryRecord
		}
		material[i] = value
	}
	snapshotID, eventID := material[0], material[1]
	if !canonicalRunID(snapshotID) || !manualFireStreamID(eventID) {
		return nil, ErrFanoutInitialDeliveryRecord
	}
	for _, digest := range material[2:6] {
		if !snapshotDigestText(digest) {
			return nil, ErrFanoutInitialDeliveryRecord
		}
	}
	cfg := s.description.Config
	prefix, ok := fields[13].([]any)
	if !ok || len(prefix) != int(root.DeliveryCursor/cfg.FanoutDeliveryBatchSize) {
		return nil, ErrFanoutInitialDeliveryRecord
	}
	if len(prefix) > 0 {
		digest := sha256.Sum256([]byte(material[7]))
		if !snapshotDigestText(material[6]) || len(material[7]) > MaxFanoutDeliveryRootProofBytes ||
			hex.EncodeToString(digest[:]) != material[8] {
			return nil, ErrFanoutInitialDeliveryRecord
		}
	} else if material[6] != "" || material[7] != "" || material[8] != "" {
		return nil, ErrFanoutInitialDeliveryRecord
	}
	previous := make([]fanoutDeliveryKnownBatch, 0, len(prefix))
	for index, raw := range prefix {
		marker, ok := raw.(string)
		if !ok || len(marker) == 0 || len(marker) > 256+45*int(cfg.FanoutDeliveryBatchSize) {
			return nil, ErrFanoutInitialDeliveryRecord
		}
		previous = append(previous, fanoutDeliveryKnownBatch{
			Index:  int32(index),
			Marker: marker,
		})
	}
	wire, ok := fields[15].(string)
	if !ok {
		return nil, ErrFanoutInitialDeliveryRecord
	}
	snapshot, err := parseInitialDeliverySnapshot(k, wire, root, snapshotID)
	if err != nil {
		return nil, err
	}
	count := min(cfg.FanoutDeliveryBatchSize, root.ShardTotal-root.DeliveryCursor)
	targets, err := parseInitialDeliveryTargets(k, root, fields[14], snapshot.Members, count)
	if err != nil {
		return nil, err
	}
	return &initialDeliveryBucket{
		prepare:      material[2],
		commitDigest: material[4],
		beginDigest:  material[3],
		planIntent:   material[6],
		proof:        material[7],
		proofDigest:  material[8],
		priorBatches: previous,
		snapshot:     snapshot,
		snapshotWire: wire,
		description: FanoutInitialDeliveryWindowDescription{
			FanoutID:         root.FanoutID,
			Bucket:           root.Bucket,
			RootRunID:        root.RootRunID,
			Cursor:           root.DeliveryCursor,
			NextCursor:       root.DeliveryCursor + count,
			ShardTotal:       root.ShardTotal,
			CommittedAt:      committed,
			CreateDeadlineAt: createDeadline,
			CommitEventID:    eventID,
			SnapshotID:       snapshotID,
			ShardPlanDigest:  material[5],
			BucketObservedAt: bucketAt,
			Targets:          targets,
		},
	}, nil
}

// parseInitialDeliverySnapshot 业务作用：核对首投原成员快照的规范字节与跨实现摘要，保护原目标顺序。
// 参数说明：
// - k：决定原快照摘要命名空间的 Keyspace。
// - text：原槽回执中的有界 Base64 快照。
// - root：读取目标时使用的原 Worker 及物理分片范围。
// - id：原根持久保存的短快照身份。
// 返回：原冻结快照或证据拒绝，历史成员不授予当前注册权威。
func parseInitialDeliverySnapshot(k *Keyspace, text string, root FanoutRootRecordDescription, id string) (ClusterSnapshotDescription, error) {
	var snapshot ClusterSnapshotDescription
	if len(text) == 0 || len(text) > 2*1024*1024 {
		return snapshot, ErrFanoutInitialDeliveryRecord
	}
	payload, err := base64.StdEncoding.Strict().DecodeString(text)
	if err != nil || base64.StdEncoding.EncodeToString(payload) != text ||
		json.Unmarshal(payload, &snapshot) != nil || snapshot.SnapshotID != id ||
		snapshot.WorkerName != root.WorkerName || len(snapshot.Members) != int(root.ShardTotal) {
		return ClusterSnapshotDescription{}, ErrFanoutInitialDeliveryRecord
	}
	canonical, err := json.Marshal(snapshot)
	if err != nil || !bytes.Equal(payload, canonical) {
		return ClusterSnapshotDescription{}, ErrFanoutInitialDeliveryRecord
	}
	projection := make([]SnapshotDigestMember, 0, len(snapshot.Members))
	for _, member := range snapshot.Members {
		projection = append(projection, SnapshotDigestMember{
			NodeIdentity:      member.NodeIdentity,
			ExecutorID:        member.ExecutorID,
			HeartbeatRevision: member.HeartbeatRevision,
		})
	}
	digest, err := k.SnapshotDigest(snapshot.WorkerName, snapshot.SelectedAt, projection)
	if err != nil || digest != snapshot.SnapshotDigest || digest[:32] != id {
		return ClusterSnapshotDescription{}, ErrFanoutInitialDeliveryRecord
	}
	return snapshot, nil
}

// parseInitialDeliveryTargets 业务作用：将下一段仍未首投的分片逐个绑定到原快照和确定性的物理执行定位。
// 参数说明：
// - k：原布局的身份派生入口。
// - root：原已发游标与稳定 Fanout 身份。
// - raw：下一批同槽控制定位。
// - members：经过原摘要复验的有序成员。
// - count：本次实际批次中应当存在的全部目标数。
// 返回：全批有限目标或整体拒绝，不交付缺失子集。
func parseInitialDeliveryTargets(k *Keyspace, root FanoutRootRecordDescription, raw any, members []ExecutorMember, count int32) ([]FanoutDeliveryTarget, error) {
	rows, ok := raw.([]any)
	if !ok || count < 1 || len(rows) != int(count) {
		return nil, ErrFanoutInitialDeliveryRecord
	}
	targets := make([]FanoutDeliveryTarget, 0, count)
	for offset, raw := range rows {
		row, ok := raw.([]any)
		if !ok || len(row) != 6 {
			return nil, ErrFanoutInitialDeliveryRecord
		}
		seq := int64(root.DeliveryCursor) + int64(offset)
		member := members[seq]
		execution, executionErr := k.ExecutionKey(root.FanoutID, seq)
		shardRunID, runErr := ShardRunID(root.FanoutID, seq)
		origin, valid := row[5].(string)
		if executionErr != nil || runErr != nil || !valid || !canonicalNameWithin(origin, MaxExecutorIdentityBytes) ||
			row[0] != strconv.FormatInt(seq, 10) || row[1] != member.NodeIdentity || row[2] != member.StartupID ||
			row[3] != strconv.FormatInt(member.HeartbeatRevision, 10) || row[4] != execution ||
			member.ExecutorID != member.NodeIdentity+":"+member.StartupID {
			return nil, ErrFanoutInitialDeliveryRecord
		}
		targets = append(targets, FanoutDeliveryTarget{
			Seq:                     seq,
			ShardRunID:              shardRunID,
			ExecutionKey:            execution,
			TargetNodeIdentity:      member.NodeIdentity,
			TargetStartupID:         member.StartupID,
			TargetHeartbeatRevision: member.HeartbeatRevision,
			OriginExecutorID:        origin,
		})
	}
	return targets, nil
}

// readInitialDeliveryWait 业务作用：在原普通槽复验同一提交仍处于等待，只有两个槽都成立后才交付下一批观察。
// 参数说明：
// - ctx：两次读取的原截止。
// - k：原调度分片所属的私有 Keyspace。
// - root：原普通根、业务身份和已发范围。
// - bucket：前一槽获得的提交事实和原桶时刻。
// - started：第一次观察发起时的本地单调时刻，用于限制跨槽跨度。
// - purpose：固定的观察、投递证明、首批准备材料或提交交接用途。
// 返回：最新只读等待时刻或明确拒绝，原期限一直固定。
func (s *runtimeProfileState) readInitialDeliveryWait(ctx context.Context, k *Keyspace, root FanoutRootRecordDescription, bucket *initialDeliveryBucket, started time.Time, purpose string) error {
	run, runErr := k.Run(root.RootScheduleShard, root.RootRunID)
	shard, shardErr := k.Shard(root.RootScheduleShard)
	definition, definitionErr := k.Job(root.RootScheduleShard, root.RootJobName)
	if runErr != nil || shardErr != nil || definitionErr != nil {
		return ErrFanoutInitialDeliveryInput
	}
	if err := layoutCallContext(ctx); err != nil {
		return err
	}
	d := &bucket.description
	cfg := s.description.Config
	keys := []string{run, shard.Waiting, shard.Running, definition.Definition, shard.Fences, shard.Leases}
	args := []any{
		root.RootRunID, root.RootJobName, root.SchedulerQualifier, strconv.FormatInt(int64(root.RootAttempt), 10),
		root.FanoutID, d.SnapshotID, strconv.FormatInt(int64(root.ShardTotal), 10), bucket.prepare, bucket.commitDigest,
		strconv.FormatInt(d.CommittedAt, 10), d.CommitEventID, strconv.FormatInt(cfg.FanoutMaxWaitMillis, 10),
		strconv.FormatInt(cfg.ClockDriftAllowanceMillis, 10), strconv.FormatInt(d.BucketObservedAt, 10), purpose,
		d.Targets[0].OriginExecutorID, strconv.FormatInt(d.CreateDeadlineAt, 10),
	}
	raw, err := s.layout.source.client.Eval(ctx, readFanoutInitialDeliveryWaitScript, keys, args...).Result()
	if ctx.Err() != nil {
		return ErrLayoutContext
	}
	if err != nil {
		return ErrFanoutInitialDeliveryRead
	}
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 {
		return ErrFanoutInitialDeliveryRecord
	}
	if len(fields) == 1 {
		return initialDeliveryReadRejection(fields[0])
	}
	want := 5
	if purpose == "prepare" || purpose == "handoff" {
		want += len(bucket.preparation)
	}
	if len(fields) != want || fields[0] != "OK" {
		return ErrFanoutInitialDeliveryRecord
	}
	now, nowErr := fanoutDueNumber(fields[1])
	wait, waitErr := fanoutDueNumber(fields[2])
	token, tokenErr := fanoutDueNumber(fields[3])
	intent, valid := fields[4].(string)
	deadline, _ := ctx.Deadline()
	if nowErr != nil || waitErr != nil || tokenErr != nil || token <= 0 || now <= 0 || !valid ||
		(!snapshotDigestText(intent) && (purpose != "handoff" || intent != "")) ||
		wait != d.CommittedAt+cfg.FanoutMaxWaitMillis || now >= wait || d.BucketObservedAt >= wait ||
		now-d.BucketObservedAt < -cfg.ClockDriftAllowanceMillis ||
		now-d.BucketObservedAt > deadline.Sub(started).Milliseconds()+cfg.ClockDriftAllowanceMillis {
		return ErrFanoutInitialDeliveryRecord
	}
	for i, value := range fields[5:] {
		text, ok := value.(string)
		if !ok || (text == "" && i != 5) {
			return ErrFanoutInitialDeliveryRecord
		}
		bucket.preparation[i] = text
	}
	d.OrdinaryObservedAt, d.WaitDeadlineAt = now, wait
	bucket.waitIntent, bucket.rootFence = intent, token
	return nil
}

// initialDeliveryReadRejection 业务作用：将可确定的原状态变化和未完成迁移交给各自的协调路径。
// 参数说明：
// - raw：一次只读服务器观察的固定拒绝码。
// 返回：陈旧、原未完成事实或记录拒绝。
func initialDeliveryReadRejection(raw any) error {
	switch raw {
	case "CONTRACT":
		return ErrFanoutInitialDeliveryContract
	case "HANDOFF":
		return ErrFanoutInitialDeliveryHandoff
	case "STALE":
		return ErrFanoutInitialDeliveryStale
	case "UNSETTLED":
		return ErrFanoutInitialDeliveryUnsettled
	default:
		return ErrFanoutInitialDeliveryRecord
	}
}
