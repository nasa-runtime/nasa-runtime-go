package job

import (
	"context"
	_ "embed"
	"encoding/hex"
	"strconv"
	"time"
)

//go:embed lua/read_due_native_fanout_wait.lua
var readDueNativeFanoutWaitScript string

//go:embed lua/seal_absent_native_fanout_creation.lua
var sealAbsentNativeFanoutCreationScript string

// FanoutWaitingSweepResult 记录一个普通分片的创建到期对账。OrdinaryFinished 累计本轮确认的普通结束。
type FanoutWaitingSweepResult struct {
	Observed               int
	Stale                  int
	AdvanceRequired        int
	MissingRootDefinition  int
	CreationsProtected     int
	OrdinaryFinished       int
	CancellationsProtected int
	CancellationsAdopted   int
}

// SweepWaiting 业务作用：从原普通分片等待索引收敛原生缺桶创建或关闭已经到期的子任务等待。
// 参数说明：
// - ctx：同一轮索引查询、桶保护和普通收尾的真实预算，剩余最多30秒。
// - shard：本布局的原普通调度分片。
// - roots：本运行实例的普通任务目录；缺席时保留各根的现有协调责任。
// 返回：本轮确认的保护和收尾进度。删除范围内的尝试计入 Stale 并留给删除入口。结果未知时关闭本监视器的新操作。
func (m *FanoutMonitor) SweepWaiting(ctx context.Context, shard uint32, roots *HandlerCatalog) (result FanoutWaitingSweepResult, err error) {
	return m.sweepWaiting(ctx, shard, roots, false)
}

// sweepWaiting 业务作用：在同一监视准入下接续已提交的超时，普通处理节点继续核对未完成的到期尝试。
// 参数说明：
// - ctx：本次分片的真实期限。
// - shard：原布局的普通分片。
// - roots：本机冻结的普通任务目录。
// - publicationsOnly：没有普通角色的受管节点仅接续已经提交的结果。
// 返回：已确认的普通收尾计数或首个错误，写后结果不明时关闭同一监视器。
func (m *FanoutMonitor) sweepWaiting(ctx context.Context, shard uint32, roots *HandlerCatalog, publicationsOnly bool) (result FanoutWaitingSweepResult, err error) {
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
	scanLimit := limit
	if publicationsOnly {
		scanLimit = 1
	}
	publications := nativeTimeoutScan{
		limit:  min(limit, 64),
		cursor: s.timeoutHistory[shard],
	}
	due, err := layout.scanRunIndexDue(ctx, shard, scanLimit, RunDueWaiting, &publications)
	if err != nil {
		return result, err
	}
	// 先兑现先前已提交的普通结果。即使等待索引为空或本机未登记原任务，持久凭据仍可驱动桶公布。
	if len(publications.members) > 0 || len(publications.events) > 0 {
		if err := s.replayNativeTimeouts(ctx, due.description, &publications); err != nil {
			return result, err
		}
	}
	// 整页证据已采用才记住最后观察的事件。流尾只代表本次读取结束，后来的旧写方仍可能追加超时。
	s.timeoutHistory[shard] = publications.cursor
	if publicationsOnly {
		return result, nil
	}
	for _, entry := range due.description.Entries {
		result.Observed++
		if err := s.sweepWaitingEntry(ctx, layout, roots, due.description, entry, &result); err != nil {
			return result, err
		}
	}
	return result, nil
}

// sweepWaitingEntry 业务作用：以原普通 Run 身份和本地业务目录选择当前到期协调路径。
// 参数说明：
// - ctx：本轮剩余期限。
// - layout：原调度分片所属布局。
// - roots：本实例可收尾的普通任务目录。
// - due：原等待索引快照的来源和时刻。
// - entry：一条真实到期定位。
// - result：当前已确认进度的累计。
// 返回：当前已处理、确定仍由其它流程负责或第一处固定错误。
func (s *fanoutMonitorState) sweepWaitingEntry(ctx context.Context, layout *Layout, roots *HandlerCatalog,
	due *RunDueDescription, entry RunDueEntry, result *FanoutWaitingSweepResult,
) error {
	record, err := layout.ReadRun(ctx, due.Shard, entry.RunID)
	if err != nil {
		return err
	}
	if record == nil {
		result.Stale++
		return nil
	}
	run := *record.description
	if run.State != StateWaitingChildren && (run.State != StateFanoutCreating || run.CreateDeadlineAt != entry.DueAt) {
		result.Stale++
		return nil
	}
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
	progress, err := s.profile.progressNativeFanoutWaiting(ctx, run, entry.DueAt, due.RedisNow)
	if progress.creationProtected {
		result.CreationsProtected++
	}
	if progress.ordinaryFinished {
		result.OrdinaryFinished++
	}
	switch err {
	case nil:
		switch progress.cancellationCode {
		case "OK":
			result.CancellationsProtected++
		case "ADOPTED":
			result.CancellationsAdopted++
		}
	case ErrFanoutInitialDeliveryStale:
		result.Stale++
	case ErrFanoutInitialDeliveryContract, ErrFanoutTerminalCoordination:
		result.AdvanceRequired++
	default:
		return err
	}
	return nil
}

type nativeFanoutWaitingProof struct {
	shardTotal int64
	ordinaryAt int64
	due        int64
	protected  int64
	bucketAt   int64
	intent     string
	sealIntent string
	deleted    bool
}

type nativeFanoutWaitingProgress struct {
	creationProtected bool
	ordinaryFinished  bool
	cancellationCode  string
}

// progressNativeFanoutWaiting 业务作用：在同一来源额度内保护缺桶创建或已到期的原生子任务等待。
// 参数说明：
// - ctx：跨槽动作的原期限。
// - run：本次等待扫描选出的同一普通创建或等待尝试。
// - due：已观察的原普通等待截止。
// - observed：原到期索引使用的同槽采样时刻。
// 返回：真实确认的缺席或取消保护，以及当前原结果。写入无法确认时保留原责任并关闭新操作。
func (p *RuntimeProfile) progressNativeFanoutWaiting(ctx context.Context, run RunRecordDescription, due, observed int64) (result nativeFanoutWaitingProgress, err error) {
	s := p.state
	if err := layoutCallContext(ctx); err != nil {
		return result, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		return result, ErrSourceBusy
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
		if err == ErrFanoutRootWatchUnknown || err == ErrFanoutRootFinishUnknown || err == ErrFanoutInitialDeliveryUnsettled ||
			err == ErrFanoutRootWaitingUnknown {
			// 桶可能已保护或普通根已经收尾。保留各自持久状态并关闭本监视器的新操作。
			protectFanoutHandlerUnsettled(ctx, true)
			protectOrdinaryUnknown(ctx, err)
		}
	}()
	result, err = s.progressDueNativeFanoutWaiting(ctx, run, due, observed, &pending)
	completed = true
	return result, err
}

// progressDueNativeFanoutWaiting 业务作用：刷新普通到期观察，按原当前阶段建立缺席保护或关闭子任务执行。
// 参数说明：
// - ctx：已持有来源额度的原调用期限。
// - run：此次到期的普通原生尝试。
// - due：普通槽原索引的固定截止。
// - observed：原索引真实服务端时刻。
// - pending：当前可能已经发送写命令的阶段，供异常退出保留责任。
// 返回：已确认的缺席或取消保护及当前普通结果。独立合同保留其原协调入口。
func (s *runtimeProfileState) progressDueNativeFanoutWaiting(ctx context.Context, run RunRecordDescription, due, observed int64, pending *error) (nativeFanoutWaitingProgress, error) {
	var result nativeFanoutWaitingProgress
	if err := s.readFanoutDeliveryMarkers(ctx); err != nil {
		return result, err
	}
	k := &Keyspace{state: s.layout.keyspace}
	deadline, _ := ctx.Deadline()
	budget := time.Until(deadline).Milliseconds()
	if budget <= 0 {
		return result, ErrLayoutContext
	}
	proof, err := s.readDueNativeFanoutRun(ctx, k, run, due, observed, false)
	if err != nil {
		return result, err
	}
	if run.State == StateWaitingChildren {
		result.cancellationCode, _, err = s.protectNativeFanoutCancellation(ctx, k, nativeFanoutCancellationScope{
			run:      run,
			total:    proof.shardTotal,
			due:      due,
			observed: proof.ordinaryAt,
			budget:   budget,
			reason:   "WAIT_TIMEOUT",
		}, pending)
		return result, err
	}
	if err := s.sealMissingNativeFanout(ctx, k, run, proof, budget, false, pending); err != nil {
		return result, err
	}
	result.creationProtected = true
	if err := s.finishProtectedNativeAbsence(ctx, k, run, proof, budget, pending); err != nil {
		return result, err
	}
	result.ordinaryFinished = true
	// 普通终态和唯一完成事件已持久确认，旧原生看门此后才可从保护键读到创建超时。
	return result, s.publishNativeTimeout(ctx, k, run, proof, budget, pending)
}

// readDueNativeFanoutRun 业务作用：在普通槽确认到期尝试的定义修订属于超时或删除流程，删除入口还须持有该任务的清理责任。
// 参数说明：
// - ctx：当前普通读及后续保护的共同期限。
// - k：原普通槽的键派生入口。
// - run：从原普通分片读取的尝试和快照身份。
// - due：原等待索引给出的真实截止。
// - observed：原扫描已确认的到期时刻。
// - deleted：由原 reaping 持久候选发起时为真，直接读取已到期的当前原截止。
// 返回：普通确认时刻、原截止、原物理范围和保护摘要，或当前固定拒绝。
func (s *runtimeProfileState) readDueNativeFanoutRun(ctx context.Context, k *Keyspace, run RunRecordDescription, due, observed int64,
	deleted bool,
) (*nativeFanoutWaitingProof, error) {
	index, indexErr := k.Shard(run.Shard)
	key, keyErr := k.Run(run.Shard, run.RunID)
	definition, definitionErr := k.Job(run.Shard, run.JobName)
	derived, identityErr := FanoutID(run.RunID, int64(run.RootAttempt))
	state, stateErr := run.State.WireName()
	if indexErr != nil || keyErr != nil || definitionErr != nil || identityErr != nil || derived != run.FanoutID ||
		!canonicalRunID(run.SnapshotID) || stateErr != nil {
		return nil, ErrFanoutInitialDeliveryRecord
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	attempt := strconv.FormatInt(int64(run.RootAttempt), 10)
	cutoff := strconv.FormatInt(due, 10)
	keys := []string{key, index.Waiting, index.Leases, index.Running, index.Fences, definition.Definition, index.Visible, definition.WaitQueue}
	args := []any{run.RunID, run.JobName, run.Qualifier, run.FanoutID, run.SnapshotID, attempt, run.AttemptToken, run.Owner,
		cutoff, strconv.FormatInt(observed, 10), state, strconv.FormatInt(run.CreateDeadlineAt, 10)}
	fieldCount := 3
	if deleted {
		keys = append(keys, index.Reaping)
		args = append(args, "JOB_DELETED")
		fieldCount++
	}
	raw, err := s.layout.source.client.Eval(ctx, readDueNativeFanoutWaitScript, keys, args...).Result()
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
	if !ok || len(fields) != fieldCount || fields[0] != "OK" {
		return nil, ErrFanoutInitialDeliveryRecord
	}
	total, totalErr := fanoutDueNumber(fields[1])
	now, nowErr := fanoutDueNumber(fields[2])
	if totalErr != nil || total <= 0 || total > int64(s.description.Config.FanoutMaxMembers) || nowErr != nil || now < observed {
		return nil, ErrFanoutInitialDeliveryRecord
	}
	if deleted {
		due, err = fanoutDueNumber(fields[3])
		if err != nil || due <= 0 || due > now {
			return nil, ErrFanoutInitialDeliveryRecord
		}
		cutoff = strconv.FormatInt(due, 10)
	}
	identity := []string{run.Qualifier, run.Namespace, run.FanoutID, run.RunID, run.JobName, attempt,
		run.SnapshotID, strconv.FormatInt(total, 10), cutoff, run.AttemptToken, run.Owner}
	seal := framedJobDigest(identity...)
	intent := seal
	if deleted {
		intent = framedJobDigest(append(identity, "JOB_DELETED", state)...)
	}
	return &nativeFanoutWaitingProof{
		shardTotal: total,
		ordinaryAt: now,
		due:        due,
		intent:     hex.EncodeToString(intent[:]),
		sealIntent: hex.EncodeToString(seal[:]),
		deleted:    deleted,
	}, nil
}

// sealMissingNativeFanout 业务作用：持久封闭缺席桶；仅在删除权威或普通超时终态已确认后向原生看门提供对应结果。
// 参数说明：
// - ctx：两槽共享的实际期限。
// - k：原桶键派生入口。
// - run：原普通创建或子任务等待的身份。
// - proof：原普通时刻、物理范围与稳定摘要；普通超时回填后使用同一次保护时刻发布结果。
// - budget：取得普通快照前剩余的跨槽时限。
// - publishTimeout：普通失败终态取得确定回执后才可公布原生超时结果。
// - pending：发送异常时用来保留可能的桶保护。
// 返回：原屏障已确认，或实际桶先赢、存储不完整及写后结果未知。
func (s *runtimeProfileState) sealMissingNativeFanout(ctx context.Context, k *Keyspace, run RunRecordDescription,
	proof *nativeFanoutWaitingProof, budget int64, publishTimeout bool, pending *error,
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
		run.Qualifier, strconv.FormatInt(proof.shardTotal, 10), strconv.FormatInt(proof.due, 10), run.SnapshotID, proof.intent,
		strconv.FormatInt(proof.ordinaryAt, 10), strconv.FormatInt(drift, 10), strconv.FormatInt(budget, 10),
	}
	if proof.deleted {
		args = append(args, "JOB_DELETED", proof.sealIntent)
	} else if publishTimeout {
		args = append(args, "CONFIRMED_TIMEOUT", strconv.FormatInt(proof.protected, 10))
	}
	if err := layoutCallContext(ctx); err != nil {
		return err
	}
	if fanoutControlContextClosed(ctx) {
		return ErrFanoutRootWatchClosed
	}
	// 原范围无执行事实才可持久封闭缺席桶。普通槽在确认保护前保留原结果与串行权威。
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
	if protectedErr != nil || nowErr != nil || protected <= 0 || protected > now || proof.due-protected > drift ||
		proof.ordinaryAt-now > drift || now-proof.ordinaryAt > budget+drift || fields[0] == "OK" && protected != now {
		return *pending
	}
	proof.protected, proof.bucketAt = protected, now
	*pending = nil
	return nil
}

// finishProtectedNativeAbsence 业务作用：按已持久的原超时或删除缺席保护完成同一普通尝试，并由原槽交接队首。
// 参数说明：
// - ctx：原扫描的剩余期限。
// - k：原普通槽的键派生入口。
// - run：仍由当前创建或等待尝试持有的普通根。
// - proof：已经确认的同一桶缺席保护。
// - budget：两槽交接的上界。
// - pending：普通终态曾经送出后的可能责任。
// 返回：真实普通完成或固定拒绝；已发送后结果无法确认时保留责任。
func (s *runtimeProfileState) finishProtectedNativeAbsence(ctx context.Context, k *Keyspace, run RunRecordDescription,
	proof *nativeFanoutWaitingProof, budget int64, pending *error,
) error {
	terminal := protectedNativeAbsenceTerminal(run, proof)
	keys, args, outcome, err := s.fanoutRootFinishPacket(k, terminal, budget)
	if err != nil {
		return err
	}
	digest := framedJobDigest(args[12].(string), proof.intent)
	args[12] = hex.EncodeToString(digest[:])
	if proof.deleted {
		state, err := run.State.WireName()
		if err != nil {
			return ErrFanoutRootFinishInput
		}
		args = append(args, "NATIVE_ABSENT_DELETE", run.SnapshotID, proof.intent, strconv.FormatInt(proof.due, 10), run.AttemptToken, run.Owner, state)
	} else {
		keys = append(keys, keys[1]+nativeTimeoutPublicationSuffix)
		args = append(args, "NATIVE_ABSENT", run.SnapshotID, proof.intent, strconv.FormatInt(proof.due, 10), run.AttemptToken, run.Owner,
			strconv.FormatInt(proof.protected, 10), nativeTimeoutMember(run, proof))
	}
	if err := layoutCallContext(ctx); err != nil {
		return err
	}
	if fanoutControlContextClosed(ctx) {
		return ErrFanoutRootFinishClosed
	}
	// 先复验原 owner、token、截止及当前删除权威，完成本 Run 后才释放串行队首。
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

// protectedNativeAbsenceTerminal 业务作用：按原尝试和封桶时刻形成普通槽完成意图，供首次提交与存量凭据核对共用。
// 参数说明：
// - run：原运行、普通分片和 Fanout 身份。
// - proof：当前缺席保护的范围、时刻及确定的原因。
// 返回：与原普通结果对应的桶描述，不产生物理根或完成事件。
func protectedNativeAbsenceTerminal(run RunRecordDescription, proof *nativeFanoutWaitingProof) *FanoutTerminalRecord {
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
	if proof.deleted {
		terminal.description.State = FanoutRootCancelled
		terminal.description.ErrorType = "JOB_DELETED"
		terminal.description.CancelReason = "JOB_DELETED"
	}
	return terminal
}
