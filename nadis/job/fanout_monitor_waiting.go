package job

import (
	"context"
	_ "embed"
	"encoding/hex"
	"strconv"
	"time"
)

//go:embed lua/read_native_absent_fanout_wait.lua
var readNativeAbsentFanoutWaitScript string

//go:embed lua/seal_absent_native_fanout_creation.lua
var sealAbsentNativeFanoutCreationScript string

// FanoutWaitingSweepResult 记录一个普通分片的创建到期对账。OrdinaryFinished 累计本轮确认的普通结束。
type FanoutWaitingSweepResult struct {
	Observed              int
	Stale                 int
	AdvanceRequired       int
	MissingRootDefinition int
	CreationsProtected    int
	OrdinaryFinished      int
}

// SweepWaiting 业务作用：从原普通分片的等待索引收敛到期且仍缺桶的原生创建尝试。
// 参数说明：
// - ctx：同一轮索引查询、桶保护和普通收尾的真实预算，剩余最多30秒。
// - shard：本布局的原普通调度分片。
// - roots：本运行实例的普通任务目录；缺席时保留各根的现有协调责任。
// 返回：真实已确认的保护、收尾或待原流程协调的候选。结果未知时关闭本监视器的新操作。
func (m *FanoutMonitor) SweepWaiting(ctx context.Context, shard uint32, roots *HandlerCatalog) (result FanoutWaitingSweepResult, err error) {
	if m == nil || m.state == nil {
		return result, ErrFanoutMonitorInput
	}
	s := m.state
	if roots != nil && (roots.state == nil || roots.state.profile != s.profile.state) {
		return result, ErrFanoutMonitorInput
	}
	release, err := s.reserveSweep(ctx)
	if err != nil {
		return result, err
	}
	defer func() {
		release(err)
	}()
	layout := &Layout{state: s.profile.state.layout}
	limit := min(uint32(s.profile.state.description.Config.ScanBatchSize), uint32(MaxRunDueScanItems))
	due, err := layout.ScanWaitingDue(ctx, shard, limit)
	if err != nil {
		return result, err
	}
	for _, entry := range due.description.Entries {
		result.Observed++
		if err := s.sweepWaitingCreation(ctx, layout, roots, due.description, entry, &result); err != nil {
			return result, err
		}
	}
	return result, nil
}

// sweepWaitingCreation 业务作用：以普通 Run 身份和本地业务定义选择当前缺桶创建候选。
// 参数说明：
// - ctx：本轮剩余期限。
// - layout：原调度分片所属布局。
// - roots：本实例可收尾的普通任务目录。
// - due：原等待索引快照的来源和时刻。
// - entry：一条真实到期定位。
// - result：当前已确认进度的累计。
// 返回：当前已处理、确定仍由其它流程负责或第一处固定错误。
func (s *fanoutMonitorState) sweepWaitingCreation(ctx context.Context, layout *Layout, roots *HandlerCatalog,
	due *RunDueDescription, entry RunDueEntry, result *FanoutWaitingSweepResult,
) error {
	record, err := layout.ReadRun(ctx, due.Shard, entry.RunID)
	if err != nil {
		return err
	}
	if record != nil && record.description.State == StateWaitingChildren {
		result.AdvanceRequired++
		return nil
	}
	if record == nil || record.description.State != StateFanoutCreating || record.description.CreateDeadlineAt != entry.DueAt {
		result.Stale++
		return nil
	}
	run := *record.description
	if roots == nil {
		result.MissingRootDefinition++
		return nil
	}
	if _, err := roots.Resolve(run.JobName); err != nil {
		if err == ErrHandlerNotFound {
			result.MissingRootDefinition++
			return nil
		}
		return err
	}
	protected, err := s.profile.finishMissingNativeFanout(ctx, run, due.RedisNow)
	if protected {
		result.CreationsProtected++
	}
	switch err {
	case nil:
		result.OrdinaryFinished++
	case ErrFanoutInitialDeliveryStale:
		result.Stale++
	case ErrFanoutInitialDeliveryContract, ErrFanoutTerminalCoordination:
		result.AdvanceRequired++
	default:
		return err
	}
	return nil
}

type missingNativeFanoutProof struct {
	shardTotal int64
	ordinaryAt int64
	protected  int64
	bucketAt   int64
	intent     string
}

// finishMissingNativeFanout 业务作用：按先保护原缺席桶再完成普通根的顺序收敛同一到期创建。
// 参数说明：
// - ctx：跨槽动作的原期限。
// - run：本次等待扫描选出的同一普通创建尝试。
// - observed：原到期索引使用的同槽采样时刻。
// 返回：已确认缺席保护与当前普通结果；任何已送出而无法确认的动作保留原责任。
func (p *RuntimeProfile) finishMissingNativeFanout(ctx context.Context, run RunRecordDescription, observed int64) (protected bool, err error) {
	s := p.state
	if err := layoutCallContext(ctx); err != nil {
		return false, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		return false, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed := false
	var pending error
	defer func() {
		if !completed {
			_ = recover()
			err = pending
			if err == nil {
				err = ErrFanoutRootWatchVerification
			}
		}
		if err == ErrFanoutRootWatchUnknown || err == ErrFanoutRootFinishUnknown || err == ErrFanoutInitialDeliveryUnsettled {
			// 旧创建可能已被封锁，普通根可能已收尾。保留各自持久状态并关闭本监视器的新操作。
			protectFanoutHandlerUnsettled(ctx, true)
			protectOrdinaryUnknown(ctx, err)
		}
	}()
	protected, err = s.finishNativeAbsence(ctx, run, observed, &pending)
	completed = true
	return protected, err
}

// finishNativeAbsence 业务作用：刷新普通创建索引，建立完全缺桶时的保护，再复用普通根完成合同。
// 参数说明：
// - ctx：已持有来源额度的原调用期限。
// - run：此次到期原生普通尝试。
// - observed：原索引真实服务端时刻。
// - pending：当前可能已经发送写命令的阶段，供异常退出保留责任。
// 返回：保护是否已确认以及普通结束的具体结局。现有桶或独立合同保留原协调入口。
func (s *runtimeProfileState) finishNativeAbsence(ctx context.Context, run RunRecordDescription, observed int64, pending *error) (bool, error) {
	if err := s.readFanoutDeliveryMarkers(ctx); err != nil {
		return false, err
	}
	k := &Keyspace{state: s.layout.keyspace}
	deadline, _ := ctx.Deadline()
	budget := time.Until(deadline).Milliseconds()
	if budget <= 0 {
		return false, ErrLayoutContext
	}
	proof, err := s.readMissingNativeFanoutRun(ctx, k, run, observed)
	if err != nil {
		return false, err
	}
	if err := s.sealMissingNativeFanout(ctx, k, run, proof, budget, pending); err != nil {
		return false, err
	}
	return true, s.finishProtectedNativeAbsence(ctx, k, run, proof, budget, pending)
}

// readMissingNativeFanoutRun 业务作用：确认原普通截止和控制权仍属于同一原生创建尝试。
// 参数说明：
// - ctx：当前普通读及后续保护的共同期限。
// - k：原普通槽的键派生入口。
// - run：从原普通分片读取的尝试和快照身份。
// - observed：原扫描已确认的到期时刻。
// 返回：本次普通确认时刻、原物理范围及独立保护摘要；不发布信号或变更普通根。
func (s *runtimeProfileState) readMissingNativeFanoutRun(ctx context.Context, k *Keyspace, run RunRecordDescription, observed int64) (*missingNativeFanoutProof, error) {
	index, indexErr := k.Shard(run.Shard)
	key, keyErr := k.Run(run.Shard, run.RunID)
	definition, definitionErr := k.Job(run.Shard, run.JobName)
	derived, identityErr := FanoutID(run.RunID, int64(run.RootAttempt))
	if indexErr != nil || keyErr != nil || definitionErr != nil || identityErr != nil || derived != run.FanoutID ||
		!canonicalRunID(run.SnapshotID) || run.Owner == "" {
		return nil, ErrFanoutInitialDeliveryRecord
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	attempt := strconv.FormatInt(int64(run.RootAttempt), 10)
	cutoff := strconv.FormatInt(run.CreateDeadlineAt, 10)
	keys := []string{key, index.Waiting, index.Leases, index.Running, index.Fences, definition.Definition, index.Visible, definition.WaitQueue}
	args := []any{run.RunID, run.JobName, run.Qualifier, run.FanoutID, run.SnapshotID, attempt, run.AttemptToken, run.Owner, cutoff, strconv.FormatInt(observed, 10)}
	raw, err := s.layout.source.client.Eval(ctx, readNativeAbsentFanoutWaitScript, keys, args...).Result()
	if ctx.Err() != nil {
		return nil, ErrLayoutContext
	}
	if err != nil {
		return nil, ErrFanoutInitialDeliveryRead
	}
	fields, ok := raw.([]any)
	if ok && len(fields) == 1 {
		return nil, initialDeliveryReadRejection(fields[0])
	}
	if !ok || len(fields) != 3 || fields[0] != "OK" {
		return nil, ErrFanoutInitialDeliveryRecord
	}
	total, totalErr := fanoutDueNumber(fields[1])
	now, nowErr := fanoutDueNumber(fields[2])
	if totalErr != nil || total <= 0 || total > int64(s.description.Config.FanoutMaxMembers) || nowErr != nil || now < observed {
		return nil, ErrFanoutInitialDeliveryRecord
	}
	intent := framedJobDigest(run.Qualifier, run.Namespace, run.FanoutID, run.RunID, run.JobName, attempt,
		run.SnapshotID, strconv.FormatInt(total, 10), cutoff, run.AttemptToken, run.Owner)
	return &missingNativeFanoutProof{
		shardTotal: total,
		ordinaryAt: now,
		intent:     hex.EncodeToString(intent[:]),
	}, nil
}

// sealMissingNativeFanout 业务作用：在原桶确实为空时持久阻断迟到的原生创建，并确认该保护属于当前原尝试。
// 参数说明：
// - ctx：两槽共享的实际期限。
// - k：原桶键派生入口。
// - run：原普通创建身份及截止。
// - proof：原普通时刻、原分片范围与稳定保护摘要，确认后保存桶时刻。
// - budget：取得普通快照前剩余的跨槽时限。
// - pending：发送异常时用来保留可能的桶保护。
// 返回：原屏障已确认，或实际桶先赢、存储不完整及写后结果未知。
func (s *runtimeProfileState) sealMissingNativeFanout(ctx context.Context, k *Keyspace, run RunRecordDescription,
	proof *missingNativeFanoutProof, budget int64, pending *error,
) error {
	bucket, bucketErr := k.FanoutBucket(run.FanoutID)
	root, rootErr := k.FanoutRoot(run.FanoutID)
	index, indexErr := k.Fanout(bucket)
	if bucketErr != nil || rootErr != nil || indexErr != nil {
		return ErrFanoutInitialDeliveryInput
	}
	keys := make([]string, 0, 6+proof.shardTotal)
	keys = append(keys, root, index.Roots, index.GC, index.Receipts, index.Ready, index.Leases)
	for seq := int64(0); seq < proof.shardTotal; seq++ {
		shard, err := k.FanoutShard(run.FanoutID, seq)
		if err != nil {
			return ErrFanoutInitialDeliveryInput
		}
		keys = append(keys, shard)
	}
	drift := s.description.Config.ClockDriftAllowanceMillis
	args := []any{
		run.FanoutID, run.RunID, strconv.FormatInt(int64(run.RootAttempt), 10), run.JobName, strconv.FormatUint(uint64(run.Shard), 10),
		run.Qualifier, strconv.FormatInt(proof.shardTotal, 10), strconv.FormatInt(run.CreateDeadlineAt, 10), run.SnapshotID, proof.intent,
		strconv.FormatInt(proof.ordinaryAt, 10), strconv.FormatInt(drift, 10), strconv.FormatInt(budget, 10),
	}
	if err := layoutCallContext(ctx); err != nil {
		return err
	}
	if fanoutControlContextClosed(ctx) {
		return ErrFanoutRootWatchClosed
	}
	// 保护只在原桶全范围无实际执行事实时生效。此处确认之前不能向普通槽发布失败或交接队首。
	*pending = ErrFanoutRootWatchUnknown
	raw, err := s.layout.source.client.Eval(ctx, sealAbsentNativeFanoutCreationScript, keys, args...).Result()
	if err != nil {
		return *pending
	}
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 {
		return *pending
	}
	if len(fields) == 1 {
		switch fields[0] {
		case "EXISTS":
			return ErrFanoutTerminalCoordination
		case "UNSETTLED":
			return ErrFanoutInitialDeliveryUnsettled
		case "RECORD":
			return ErrFanoutInitialDeliveryRecord
		default:
			return *pending
		}
	}
	if len(fields) != 3 || fields[0] != "OK" && fields[0] != "ADOPTED" {
		return *pending
	}
	protected, protectedErr := fanoutDueNumber(fields[1])
	now, nowErr := fanoutDueNumber(fields[2])
	if protectedErr != nil || nowErr != nil || protected <= 0 || protected > now || run.CreateDeadlineAt-protected > drift ||
		proof.ordinaryAt-now > drift || now-proof.ordinaryAt > budget+drift || fields[0] == "OK" && protected != now {
		return *pending
	}
	proof.protected, proof.bucketAt = protected, now
	*pending = nil
	return nil
}

// finishProtectedNativeAbsence 业务作用：采用已持久缺席保护，将同一原生普通创建收敛为失败并按原槽合同交接队首。
// 参数说明：
// - ctx：原扫描的剩余期限。
// - k：原普通槽的键派生入口。
// - run：仍由当前创建尝试持有的普通根。
// - proof：已经确认的同一桶缺席保护。
// - budget：两槽交接的上界。
// - pending：普通终态曾经送出后的可能责任。
// 返回：真实普通完成或固定拒绝；已发送后结果无法确认时保留责任。
func (s *runtimeProfileState) finishProtectedNativeAbsence(ctx context.Context, k *Keyspace, run RunRecordDescription,
	proof *missingNativeFanoutProof, budget int64, pending *error,
) error {
	terminal := &FanoutTerminalRecord{
		description: FanoutTerminalDescription{
			Qualifier:         run.Qualifier,
			Namespace:         run.Namespace,
			FanoutID:          run.FanoutID,
			RootRunID:         run.RunID,
			RootAttempt:       run.RootAttempt,
			RootJobName:       run.JobName,
			RootScheduleShard: run.Shard,
			State:             FanoutRootFailed,
			ShardTotal:        int32(proof.shardTotal),
			ErrorType:         "FANOUT_CREATE_TIMEOUT",
			FinishedAt:        proof.protected,
			RedisNow:          proof.bucketAt,
		},
	}
	keys, args, outcome, err := s.fanoutRootFinishPacket(k, terminal, budget)
	if err != nil {
		return err
	}
	digest := framedJobDigest(args[12].(string), proof.intent)
	args[12] = hex.EncodeToString(digest[:])
	args = append(args, "NATIVE_ABSENT", run.SnapshotID, proof.intent, strconv.FormatInt(run.CreateDeadlineAt, 10), run.AttemptToken, run.Owner)
	if err := layoutCallContext(ctx); err != nil {
		return err
	}
	if fanoutControlContextClosed(ctx) {
		return ErrFanoutRootFinishClosed
	}
	// 普通槽仍须原子复验原 owner、attemptToken 和创建截止，先完成本 Run 再释放任何串行队首。
	*pending = ErrFanoutRootFinishUnknown
	raw, err := s.layout.source.client.Eval(ctx, finishFanoutRootScript, keys, args...).Result()
	if err != nil {
		return *pending
	}
	result, err := parseFanoutRootFinishReply(raw, terminal, outcome, s.description.Config.RunRetentionMillis)
	if err == ErrFanoutRootFinishRejected && result != nil && result.description.Code == "STALE" {
		return ErrFanoutInitialDeliveryStale
	}
	return err
}
