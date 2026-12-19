package job

import (
	"context"
	_ "embed"
	"strconv"
	"time"
)

//go:embed lua/read_native_fanout_initial_delivery.lua
var readNativeFanoutInitialDeliveryScript string

//go:embed lua/native_fanout_initial_wait.lua
var nativeFanoutInitialWaitScript string

type nativeInitialDeliveryObservation struct {
	expectedState string
	root          FanoutRootRecordDescription
	description   FanoutInitialDeliveryWindowDescription
	origin        string
	keys          []string
	arguments     []any
	started       time.Time
}

// ReadNativeFanoutInitialDeliveryWindow 业务作用：读取以共同原生合同建立的原冻结快照、已发范围与下一首投批次。
// 参数说明：
// - ctx：覆盖两槽只读证据核对的同一实际期限，剩余最多30秒。
// - root：来自本布局的开放原根和当前首投游标。
// 返回：两槽当前相符的有界窗口，完整已投递时返回空。未投完的原生桶仍需交接普通创建责任时返回 ErrFanoutInitialDeliveryHandoff。原生账的 ShardPlanDigest 为空；半写或证据不符时拒绝。
func (p *RuntimeProfile) ReadNativeFanoutInitialDeliveryWindow(ctx context.Context, root *FanoutRootRecord) (window *FanoutInitialDeliveryWindow, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if err := s.checkNativeFanoutInitialDeliveryRoot(root); err != nil {
		return nil, err
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		return nil, ErrSourceBusy
	}
	completed := false
	defer func() {
		<-s.layout.source.slots
		if !completed {
			_ = recover()
			window, err = nil, ErrFanoutInitialDeliveryRead
		}
	}()
	observation, err := s.readNativeFanoutInitialDeliveryWindow(ctx, *root.description)
	completed = true
	if err != nil || observation == nil {
		return nil, err
	}
	return &FanoutInitialDeliveryWindow{description: observation.description}, nil
}

// checkNativeFanoutInitialDeliveryRoot 业务作用：确认原生首投入口接受的是本布局仍开放且游标在范围内的原根。
// 参数说明：
// - root：待核对来源、状态和范围的原根观察。
// 返回：本布局开放根校验成功，否则拒绝在该范围读取或发布。
func (s *runtimeProfileState) checkNativeFanoutInitialDeliveryRoot(root *FanoutRootRecord) error {
	if root == nil || root.keyspace != s.layout.keyspace || root.description == nil {
		return ErrFanoutInitialDeliveryInput
	}
	v := root.description
	if (v.State != FanoutRootCommitted && v.State != FanoutRootWaitingChildren) ||
		v.ShardTotal < 1 || v.ShardTotal > s.description.Config.FanoutMaxMembers || v.ShardTotal > MaxSnapshotMembers ||
		v.DeliveryCursor < 0 || v.DeliveryCursor > v.ShardTotal {
		return ErrFanoutInitialDeliveryInput
	}
	return nil
}

// readNativeFanoutInitialDeliveryWindow 业务作用：在同一来源额度内读取冻结快照，再以声明键精确核对物理前缀与普通根等待。
// 参数说明：
// - ctx：已取得来源额度后的原期限。
// - root：来源、根尝试和原游标已经受检的开放根。
// 返回：有界只读观察或确切拒绝，任一槽失败时不交付部分窗口。
func (s *runtimeProfileState) readNativeFanoutInitialDeliveryWindow(ctx context.Context, root FanoutRootRecordDescription) (*nativeInitialDeliveryObservation, error) {
	observation, err := s.readNativeFanoutInitialBucket(ctx, root)
	if err != nil || observation == nil {
		return nil, err
	}
	if len(observation.description.Targets) == 0 {
		return nil, nil
	}
	k := &Keyspace{state: s.layout.keyspace}
	if err := s.readNativeFanoutInitialWait(ctx, k, root, &observation.description, observation.origin, observation.started); err != nil {
		return nil, err
	}
	return observation, nil
}

// readNativeFanoutInitialBucket 业务作用：为普通等待交接和首投建立同一份原提交、游标及完整物理范围的当前桶证明。
// 参数说明：
// - ctx：已经占用来源额度的原期限。
// - root：同布局原根及受检游标。
// 返回：有界原桶观察，已全部投递时保留原提交和已发范围；原合同、状态或证据不成立时拒绝。
func (s *runtimeProfileState) readNativeFanoutInitialBucket(ctx context.Context, root FanoutRootRecordDescription) (*nativeInitialDeliveryObservation, error) {
	if err := s.readFanoutDeliveryMarkers(ctx); err != nil {
		return nil, err
	}
	k := &Keyspace{state: s.layout.keyspace}
	key, err := k.FanoutRoot(root.FanoutID)
	if err != nil {
		return nil, err
	}
	raw, err := s.observeNativeFanoutBucket(ctx, []string{key}, []any{root.FanoutID})
	if err != nil {
		return nil, err
	}
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 {
		return nil, ErrFanoutInitialDeliveryRecord
	}
	if len(fields) == 1 {
		return nil, initialDeliveryReadRejection(fields[0])
	}
	if len(fields) != 3 || fields[0] != "SNAPSHOT" {
		return nil, ErrFanoutInitialDeliveryRecord
	}
	id, idOK := fields[1].(string)
	wire, wireOK := fields[2].(string)
	if !idOK || !wireOK || !canonicalRunID(id) {
		return nil, ErrFanoutInitialDeliveryRecord
	}
	snapshot, err := parseInitialDeliverySnapshot(k, wire, root, id)
	if err != nil {
		return nil, err
	}
	keys, args, err := s.nativeFanoutInitialDeliveryPacket(k, root, key, snapshot, wire)
	if err != nil {
		return nil, err
	}
	started := time.Now()
	// 用快照派生全部 inbox 后，原槽须重新核对原字节、物理分片和消息，旧快照不能代替当前记录。
	raw, err = s.observeNativeFanoutBucket(ctx, keys, args)
	if err != nil {
		return nil, err
	}
	if fields, ok := raw.([]any); ok && len(fields) == 2 && fields[0] == "ROUTES" {
		keys, args, err = nativeFanoutInitialRoutes(k, root, snapshot, keys, args, fields[1])
		if err != nil {
			return nil, err
		}
		// 当前目标只作派生候选。同桶重读须确认同一代次和实际 inbox，竞争变动不能成为跨槽直证。
		raw, err = s.observeNativeFanoutBucket(ctx, keys, args)
		if err != nil {
			return nil, err
		}
	}
	observation, err := s.parseNativeFanoutInitialDelivery(k, root, snapshot, raw)
	if err != nil || observation == nil {
		return nil, err
	}
	observation.root = root
	observation.keys, observation.arguments, observation.started = keys, args, started
	return observation, nil
}

// observeNativeFanoutBucket 业务作用：在既有来源额度内执行一次原桶的完整只读观察。
// 参数说明：
// - ctx：同一轮两槽观察的原期限。
// - keys：由原布局与受检目标派生的全部同槽键。
// - args：本次读快照、读候选或复验原前缀的精确合同。
// 返回：原脚本有界回复，取消及后端失败分别拒绝。
func (s *runtimeProfileState) observeNativeFanoutBucket(ctx context.Context, keys []string, args []any) (any, error) {
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	raw, err := s.layout.source.client.Eval(ctx, readNativeFanoutInitialDeliveryScript, keys, args...).Result()
	if ctx.Err() != nil {
		return nil, ErrLayoutContext
	}
	if err != nil {
		return nil, ErrFanoutInitialDeliveryRead
	}
	return raw, nil
}

// nativeFanoutInitialRoutes 业务作用：为已经首投并改派到其它节点的当前候选声明原桶物理 inbox。
// 参数说明：
// - k：原布局派生同一桶 inbox 的入口。
// - root：绑定原身份及已首投游标的读观察。
// - snapshot：原冻结成员和精确顺序。
// - keys：原布局已派生的历史物理键。
// - args：原读取载荷，末位为当前没有额外候选的声明。
// - candidate：原桶返回的有界当前交接候选。
// 返回：补齐待复验的键和候选身份，乱序、越界或仍指向本片原节点时拒绝。
func nativeFanoutInitialRoutes(k *Keyspace, root FanoutRootRecordDescription, snapshot ClusterSnapshotDescription, keys []string, args []any, candidate any) ([]string, []any, error) {
	rows, ok := candidate.([]any)
	if !ok || len(rows) == 0 || len(rows) > int(root.DeliveryCursor) {
		return nil, nil, ErrFanoutInitialDeliveryRecord
	}
	args[len(args)-1] = strconv.Itoa(len(rows))
	last := int64(-1)
	for _, value := range rows {
		row, ok := value.([]any)
		if !ok || len(row) != 5 {
			return nil, nil, ErrFanoutInitialDeliveryRecord
		}
		seq, seqErr := fanoutDueNumber(row[0])
		node, nodeOK := row[2].(string)
		startup, startupOK := row[3].(string)
		heartbeat, heartbeatErr := fanoutDueNumber(row[4])
		inbox, inboxErr := k.FanoutInbox(root.FanoutID, node)
		if seqErr != nil || seq <= last || seq >= int64(root.DeliveryCursor) || row[1] != "1" ||
			!nodeOK || node == snapshot.Members[seq].NodeIdentity || !startupOK || !canonicalName(startup) ||
			heartbeatErr != nil || heartbeat <= 0 || inboxErr != nil {
			return nil, nil, ErrFanoutInitialDeliveryRecord
		}
		last = seq
		keys = append(keys, inbox)
		args = append(args, row...)
	}
	return keys, args, nil
}

// nativeFanoutInitialDeliveryPacket 业务作用：从原范围和冻结成员派生所有显式同桶键，供 Cluster 核对原收件。
// 参数说明：
// - k：原布局私有 Keyspace。
// - root：原根身份、业务合同与已发游标。
// - key：原 Fanout 根键。
// - snapshot：经原摘要核验的成员集合。
// - wire：持久快照原 Base64 文本，脚本用它核对观察没有过期。
// 返回：同槽有界读取载荷。业务身份或键派生失败时拒绝。
func (s *runtimeProfileState) nativeFanoutInitialDeliveryPacket(k *Keyspace, root FanoutRootRecordDescription, key string,
	snapshot ClusterSnapshotDescription, wire string,
) ([]string, []any, error) {
	index, err := k.Fanout(root.Bucket)
	if err != nil {
		return nil, nil, err
	}
	codec, err := root.WireCodec.WireName()
	if err != nil {
		return nil, nil, err
	}
	policy, err := root.FailurePolicy.WireName()
	if err != nil {
		return nil, nil, err
	}
	cfg := s.description.Config
	encodedSingle := (int64(cfg.MaxParameterBytes) + 2) / 3 * 4
	// 每个分片独立补齐 Base64，累计预算包括所有原分片各自的尾部补齐。
	encodedTotal := (int64(cfg.FanoutMaxTotalParameterBytes) + 2*int64(root.ShardTotal) + 2) / 3 * 4
	keys := make([]string, 0, 6+2*int(root.ShardTotal))
	keys = append(keys, key, index.Roots, index.Completion, index.Receipts)
	args := []any{
		root.FanoutID, root.RootRunID, strconv.FormatInt(int64(root.RootAttempt), 10), root.RootJobName,
		strconv.FormatUint(uint64(root.RootScheduleShard), 10), root.SchedulerQualifier,
		root.WorkerName, strconv.FormatInt(root.ContractRevision, 10), root.SchemaID, codec,
		strconv.FormatInt(int64(root.ShardTotal), 10), strconv.FormatInt(int64(root.DeliveryCursor), 10),
		strconv.FormatInt(int64(cfg.FanoutDeliveryBatchSize), 10), strconv.FormatInt(cfg.ClockDriftAllowanceMillis, 10),
		strconv.FormatInt(int64(s.layout.description.ProtocolVersion), 10), strconv.FormatInt(encodedSingle, 10),
		strconv.FormatInt(encodedTotal, 10), snapshot.SnapshotID, wire,
		strconv.FormatInt(root.ReceiptTimeoutMillis, 10), strconv.FormatInt(int64(root.ReceiptMaxRetries), 10), policy,
		strconv.FormatInt(root.CreateDeadlineAt, 10), strconv.FormatInt(cfg.LeaseMillis, 10),
	}
	for seq, member := range snapshot.Members {
		shard, shardErr := k.FanoutShard(root.FanoutID, int64(seq))
		inbox, inboxErr := k.FanoutInbox(root.FanoutID, member.NodeIdentity)
		execution, executionErr := k.ExecutionKey(root.FanoutID, int64(seq))
		if shardErr != nil || inboxErr != nil || executionErr != nil {
			return nil, nil, ErrFanoutInitialDeliveryInput
		}
		keys = append(keys, shard, inbox)
		args = append(args, execution)
	}
	keys = append(keys, index.Ready, index.Leases)
	for seq := range snapshot.Members {
		run, err := ShardRunID(root.FanoutID, int64(seq))
		if err != nil {
			return nil, nil, ErrFanoutInitialDeliveryInput
		}
		args = append(args, run)
	}
	for _, member := range snapshot.Members {
		args = append(args, member.NodeIdentity, member.StartupID, strconv.FormatInt(member.HeartbeatRevision, 10))
	}
	args = append(args, "0")
	return keys, args, nil
}

// parseNativeFanoutInitialDelivery 业务作用：核对每个原物理坐标与冻结目标，确保连续前缀和待发区间属于同一根。
// 参数说明：
// - k：共同物理 ID 与键的派生入口。
// - root：原根与已经确认的当前读游标。
// - snapshot：原快照和目标顺序。
// - raw：原桶核对提交、消息后返回的有限结果。
// 返回：只读范围与原提交记录，完整已投递时待发范围为空；范围不一致则拒绝。
func (s *runtimeProfileState) parseNativeFanoutInitialDelivery(k *Keyspace, root FanoutRootRecordDescription, snapshot ClusterSnapshotDescription,
	raw any,
) (*nativeInitialDeliveryObservation, error) {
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
	observed, observedErr := fanoutDueNumber(fields[1])
	committed, committedErr := fanoutDueNumber(fields[2])
	creation, creationErr := fanoutDueNumber(fields[3])
	next, nextErr := fanoutDueNumber(fields[5])
	event, eventOK := fields[4].(string)
	rows, rowsOK := fields[6].([]any)
	want := min(root.ShardTotal, root.DeliveryCursor+s.description.Config.FanoutDeliveryBatchSize)
	if observedErr != nil || committedErr != nil || creationErr != nil || nextErr != nil || !eventOK || !manualFireStreamID(event) ||
		!rowsOK || len(rows) != int(root.ShardTotal) || next != int64(want) || creation != root.CreateDeadlineAt ||
		committed <= 0 || committed > observed || snapshot.SelectedAt > committed+s.description.Config.ClockDriftAllowanceMillis {
		return nil, ErrFanoutInitialDeliveryRecord
	}
	targetRows := make([]any, 0, len(rows))
	for seq, raw := range rows {
		row, ok := raw.([]any)
		want := 6
		if seq < int(root.DeliveryCursor) {
			want = 7
		}
		if !ok || len(row) != want {
			return nil, ErrFanoutInitialDeliveryRecord
		}
		if want == 7 {
			run, err := ShardRunID(root.FanoutID, int64(seq))
			if err != nil || row[6] != run {
				return nil, ErrFanoutInitialDeliveryRecord
			}
		}
		targetRows = append(targetRows, row[:6])
	}
	full := root
	full.DeliveryCursor = 0
	targets, err := parseInitialDeliveryTargets(k, full, targetRows, snapshot.Members, root.ShardTotal)
	if err != nil {
		return nil, err
	}
	for _, target := range targets {
		if target.OriginExecutorID != targets[0].OriginExecutorID {
			return nil, ErrFanoutInitialDeliveryRecord
		}
	}
	return &nativeInitialDeliveryObservation{
		description: FanoutInitialDeliveryWindowDescription{
			FanoutID:         root.FanoutID,
			Bucket:           root.Bucket,
			RootRunID:        root.RootRunID,
			Cursor:           root.DeliveryCursor,
			NextCursor:       want,
			ShardTotal:       root.ShardTotal,
			CommittedAt:      committed,
			CreateDeadlineAt: creation,
			CommitEventID:    event,
			SnapshotID:       snapshot.SnapshotID,
			BucketObservedAt: observed,
			Targets:          targets[root.DeliveryCursor:want],
		},
		origin: targets[0].OriginExecutorID,
	}, nil
}

// readNativeFanoutInitialWait 业务作用：用原普通槽实际等待截止界定首投观察，不重算等待起点。
// 参数说明：
// - ctx：两槽共同的实际期限。
// - k：原普通槽的键派生入口。
// - root：原调度任务和批次。
// - window：已经核对原提交与前缀的桶窗口，成功后补齐普通槽时刻。
// - origin：该桶冻结的原普通执行器，用于识别仍在创建的原尝试。
// - started：前一次桶核对开始时刻，约束跨槽观察跨度。
// 返回：普通根仍合法等待时成功；普通根仍持有原创建责任时返回待交接，其它不符时拒绝。
func (s *runtimeProfileState) readNativeFanoutInitialWait(ctx context.Context, k *Keyspace, root FanoutRootRecordDescription,
	window *FanoutInitialDeliveryWindowDescription, origin string, started time.Time,
) error {
	keys, args, budget, err := s.nativeFanoutInitialWaitPacket(ctx, k, root, *window, origin, started, "inspect")
	if err != nil {
		return err
	}
	raw, err := s.layout.source.client.Eval(ctx, nativeFanoutInitialWaitScript, keys, args...).Result()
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
	if len(fields) != 3 || fields[0] != "OK" || !s.parseNativeFanoutInitialWait(fields, window, budget) {
		return ErrFanoutInitialDeliveryRecord
	}
	return nil
}

// nativeFanoutInitialWaitPacket 业务作用：派生原普通槽的完整同槽坐标及与上次桶证明共享的时限。
// 参数说明：
// - ctx：两槽共同的实际期限。
// - k：原普通槽的键派生入口。
// - root：原调度任务和批次。
// - window：已确认的同桶提交及观察时刻。
// - origin：原分片冻结的普通执行器。
// - started：上一轮桶证明开始时刻。
// - mode：只读、识别交接或同槽交接的操作方式。
// 返回：同槽键、固定参数及两槽时限；无有效期限或不能派生原键时拒绝。
func (s *runtimeProfileState) nativeFanoutInitialWaitPacket(ctx context.Context, k *Keyspace, root FanoutRootRecordDescription,
	window FanoutInitialDeliveryWindowDescription, origin string, started time.Time, mode string,
) ([]string, []any, int64, error) {
	if err := layoutCallContext(ctx); err != nil {
		return nil, nil, 0, err
	}
	deadline, _ := ctx.Deadline()
	budget := deadline.Sub(started).Milliseconds()
	if budget <= 0 {
		return nil, nil, 0, ErrLayoutContext
	}
	run, runErr := k.Run(root.RootScheduleShard, root.RootRunID)
	index, indexErr := k.Shard(root.RootScheduleShard)
	definition, definitionErr := k.Job(root.RootScheduleShard, root.RootJobName)
	if runErr != nil || indexErr != nil || definitionErr != nil {
		return nil, nil, 0, ErrFanoutInitialDeliveryInput
	}
	cfg := s.description.Config
	keys := []string{run, index.Waiting, index.Running, definition.Definition, index.Fences, index.Leases}
	args := []any{
		root.RootRunID, root.RootJobName, root.SchedulerQualifier, strconv.FormatInt(int64(root.RootAttempt), 10),
		root.FanoutID, window.SnapshotID, strconv.FormatInt(int64(root.ShardTotal), 10),
		strconv.FormatInt(cfg.FanoutMaxWaitMillis, 10), strconv.FormatInt(cfg.ClockDriftAllowanceMillis, 10),
		strconv.FormatInt(window.BucketObservedAt, 10), origin, mode, strconv.FormatInt(budget, 10),
	}
	return keys, args, budget, nil
}

// parseNativeFanoutInitialWait 业务作用：只用完整且在原两槽时限内的响应确认当前原生等待。
// 参数说明：
// - fields：已核对长度及类别的三字段普通槽回应。
// - window：用于核对桶时刻并接收普通槽证明的原窗口。
// - budget：允许两槽观察间经过的毫秒数。
// 返回：时刻与原生等待期限相符时为真并保存两者；超界或损坏时保留原窗口。
func (s *runtimeProfileState) parseNativeFanoutInitialWait(fields []any, window *FanoutInitialDeliveryWindowDescription, budget int64) bool {
	now, nowErr := fanoutDueNumber(fields[1])
	waitUntil, waitErr := fanoutDueNumber(fields[2])
	cfg := s.description.Config
	drift := cfg.ClockDriftAllowanceMillis
	if nowErr != nil || waitErr != nil || now <= 0 || waitUntil <= now ||
		waitUntil-now > cfg.FanoutMaxWaitMillis+drift ||
		now-window.BucketObservedAt < -drift || now-window.BucketObservedAt > budget+drift {
		return false
	}
	window.OrdinaryObservedAt, window.WaitDeadlineAt = now, waitUntil
	return true
}
