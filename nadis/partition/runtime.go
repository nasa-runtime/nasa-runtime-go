package partition

import (
	"context"
	"encoding/json"
	"reflect"
	"time"

	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/semaphore"
)

// heartbeatExpireFactor 心跳 score 的过期系数(now + factor*period;对齐 Rust 的 3*period)。
const heartbeatExpireFactor = 3

// New 业务作用: 冻结一个消费组的配置和回调路由，构造未启动的运行时。
// 参数说明:
//   - client: 由宿主管理的 Redis 来源。
//   - cfg: 消费组配置；零值按默认策略填充。
//   - handlers: 以公开 HandlerKey 精确匹配的业务回调表，构造后复制冻结；空表只可用于未启动的发布或管理入口。
//
// 返回: 来源、配置和有限路由表有效时返回运行时；来源缺失、禁用、未知 profile、非法名称/回调、无分区或时间溢出拒绝构造，不执行 Redis 操作。
func New(client redis.UniversalClient, cfg PartitionCfg, handlers map[HandlerKey]Handler) (*PollCoordinator, error) {
	if client == nil || (reflect.ValueOf(client).Kind() == reflect.Pointer && reflect.ValueOf(client).IsNil()) {
		return nil, errConfig("partition Redis 来源不能为空")
	}
	// 总开关(对齐 Java partition.enabled;false 时 fail-fast,不构造运行时)。
	if !cfg.Enabled {
		return nil, errConfig("partition.enabled=false,拒绝构造运行时")
	}
	// 校验默认组名(cluster 下作 hash-tag,不得含 `{`/`}`/`:`)。
	if err := validateDefaultGroup(cfg.DefaultGroup); err != nil {
		return nil, err
	}
	if cfg.Count == 0 {
		return nil, errConfig("partition.count 必须 > 0")
	}
	if cfg.Profile != ProfileJavaV1 && cfg.Profile != ProfileRustV2 {
		return nil, errConfig("partition 兼容 profile 不受支持")
	}
	h, err := freezeHandlers(handlers)
	if err != nil {
		return nil, err
	}
	// 填充零值默认(BatchSize/PollTimeoutMs/InflightMax/MaxRedeliver/LockPrefix/Namespace 等)。
	rc := cfg.withDefaults()
	if cfg.BatchSize < 0 || cfg.InflightMax < 0 || rc.BatchSize > 65536 || rc.InflightMax > 65536 || rc.Count > 65536 {
		return nil, errConfig("partition 分区数、批次或在途配置超出支持范围")
	}
	shared := rc.SourceBudget
	if shared == nil {
		shared, err = NewSourceBudget(DefaultSourceLimits())
		if err != nil {
			return nil, err
		}
	}
	if err := shared.validateBatch(rc.BatchSize); err != nil {
		return nil, err
	}

	for _, value := range []uint64{
		rc.PollTimeoutMs,
		rc.RebalanceMs,
		rc.MinIdleMs,
		rc.DrainTimeoutMs,
		rc.HandlerTimeoutMs,
		rc.AutoTrimRateMs,
		rc.DataExpireMs,
	} {
		if value > uint64((1<<63-1)/int64(time.Millisecond)) {
			return nil, errConfig("partition 时间配置超出 time.Duration 可表示范围")
		}
	}

	// 单节点形态:整组就是默认组(隔离组 groups 是多 PollCoordinator 的装配关注点,
	// 由更上层为每个 group 各 New 一个;此处只 resolve 本组)。把组级覆盖合并掉(传 nil = 默认组)。
	resolved, count := rc.resolveGroup(nil)

	// 构造本组 KeyLayout(cluster 下包 {base} hash-tag 使同 slot)。
	layout := buildGroupLayout(client, resolved.DefaultGroup, resolved.Profile)

	// consumer 和心跳复用稳定节点身份，锁 holder 在每次抢占时另加独立任期身份。
	nodeID := "node-" + randToken()

	c := &PollCoordinator{
		client:       client,
		lock:         NewRedisLock(client, resolved.LockPrefix),
		layout:       layout,
		count:        count,
		cfg:          resolved,
		nodeID:       nodeID,
		eventCh:      make(chan event, int(count)*2+16),
		budget:       semaphore.NewWeighted(int64(resolved.InflightMax)),
		sourceBudget: *shared,
		handlers:     h,
		ownerCtxs:    make(map[uint32]ownerCtx),
	}
	return c, nil
}

// Start 业务作用: 准备消费 fencing 并一次性开放后台协调与消费任务。
// 参数说明:
//   - ctx: 启动准备期限，不作为启动成功后的运行期限。
//
// 返回: 成功后运行时持续工作；空消费计划、准备失败或启动期间 Shutdown 返回错误，不开放消费。
// 运行时只能启动一次，关闭后不能再次启动。
func (c *PollCoordinator) Start(ctx context.Context) error {
	if ctx == nil {
		return ErrLifecycleContext
	}
	c.lifecycleMu.Lock()
	if c.closing.Load() {
		c.lifecycleMu.Unlock()
		return ErrCoordinatorClosed
	}
	// 空消费计划会把所有记录解释为未知路由并确认丢弃，因此必须在任何准备副作用之前拒绝。
	if len(c.handlers) == 0 {
		c.lifecycleMu.Unlock()
		return errConfig("partition 至少需要一个业务 handler 才能启动消费")
	}
	if !c.started.CompareAndSwap(false, true) {
		c.lifecycleMu.Unlock()
		return errConfig("partition 组已启动,拒绝重复 Start")
	}
	startup, stopStartup := context.WithCancel(ctx)
	c.startupCancel = stopStartup
	c.startupDone = make(chan struct{})
	startupDone := c.startupDone
	c.lifecycleMu.Unlock()
	defer func() {
		// 准备过程即使异常退栈也必须结束启动责任，不能留下永远无法排干的启动等待。
		stopStartup()
		c.lifecycleMu.Lock()
		c.startupCancel = nil
		c.lifecycleMu.Unlock()
		close(startupDone)
	}()

	var meta *fenceMeta
	var err error
	if c.cfg.Profile == ProfileRustV2 {
		meta, err = bootstrap(startup, c.client, c.layout, c.cfg.Namespace, 1)
	}
	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()
	if err != nil {
		return err
	}
	// 先复验启动权限，再发布任务；准备完成不代表 Shutdown 之后仍有激活权。
	if c.closing.Load() {
		return ErrCoordinatorClosed
	}
	if err := startup.Err(); err != nil {
		return err
	}
	bgCtx, bgCancel := context.WithCancel(context.Background())
	coordCtx, coordCancel := context.WithCancel(context.Background())
	c.bgCtx = bgCtx
	c.bgCancel = bgCancel
	c.cancel = coordCancel
	c.cancelCh = coordCtx.Done()
	c.fenceMeta = meta

	// 事件接收者先就绪，再开放后台抢占；worker 使用独立任期，普通停机保留成功确认窗口。
	c.coordWG.Add(1)
	go c.coordinatorLoop(coordCtx)
	c.bgWG.Add(5)
	go c.rebalanceLoop(bgCtx)
	go c.wakeLoop(bgCtx)
	go c.controlLoop(bgCtx)
	go c.sweepLoop(bgCtx)
	go c.autoTrimLoop(bgCtx)
	return nil
}

// heartbeatNowMs 业务作用: 为成员心跳和过期判定取得 profile 对应的时间证据。
// 参数说明:
//   - ctx: 本次时钟查询的取消信号。
//
// 返回: RustV2 返回 Redis 时间，JavaV1 返回本机毫秒；查询失败返回零，由调用方放弃本轮。
func (c *PollCoordinator) heartbeatNowMs(ctx context.Context) uint64 {
	if c.cfg.Profile == ProfileRustV2 {
		ms, err := redisNowMs(ctx, c.client)
		if err != nil {
			return 0
		}
		return ms
	}
	return uint64(time.Now().UnixMilli())
}

// Publish 业务作用: 将标准事件信封写入指定物理分区。
// 参数说明:
//   - ctx: 调用方管理的发布期限。
//   - topic: 业务主题。
//   - event: 业务事件名称。
//   - p: 目标物理分区。
//   - data: 可编码业务正文或已编码 JSON。
//
// 返回: 成功返回 Redis entry ID；编码或远端失败返回错误，网络错误不证明未写入。发布不属于消费停机的等待范围。
func (c *PollCoordinator) Publish(ctx context.Context, topic, event string, p uint32, data any) (string, error) {
	if topic == "" || event == "" {
		return "", errConfig("InvalidPublish: topic/event 不得为空(topic=%q event=%q)", topic, event)
	}
	body, err := encodeEnvelope(topic, event, data)
	if err != nil {
		return "", err
	}
	c.pubSeq.Add(1)
	id, err := c.client.XAdd(ctx, &redis.XAddArgs{
		Stream: c.layout.Stream(p),
		ID:     "*",
		Values: map[string]interface{}{dataField: body},
	}).Result()
	if err != nil {
		return "", wrapRedis(err, "XADD 发布失败(分区 %d topic=%s event=%s)", p, topic, event)
	}
	return id, nil
}

// PublishRoundRobin 业务作用: 为无业务路由键的消息轮转选择物理分区。
// 参数说明:
//   - ctx: 调用方管理的发布期限。
//   - topic: 业务主题。
//   - event: 业务事件名称。
//   - data: 业务正文。
//
// 返回: 返回实际写入的 entry ID 或发布错误；轮转不提供同业务键顺序。
func (c *PollCoordinator) PublishRoundRobin(ctx context.Context, topic, event string, data any) (string, error) {
	p := uint32(c.rrCounter.Add(1)-1) % c.count
	return c.Publish(ctx, topic, event, p, data)
}

// ClaimedPartitions 业务作用: 为运行观测取得当前持有分区的独立快照。
// 参数说明: 无。
// 返回: 返回分区编号副本；空列表不证明历史 worker 或释放责任已排干。
func (c *PollCoordinator) ClaimedPartitions() []uint32 {
	return c.snapshotClaimed()
}

// ResumeParked 业务作用: 以当前 owner 凭据恢复隔离消息，并通知消费状态机重新接管。
// 参数说明:
//   - ctx: 管理操作期限。
//   - p: 隔离消息所在分区。
//
// 返回: 成功返回重发 ID；失权或转换不确定返回错误，调用方须保留原操作责任。
func (c *PollCoordinator) ResumeParked(ctx context.Context, p uint32) ([]string, error) {
	of, err := c.requireOwnerDirect(ctx, p)
	if err != nil {
		return nil, err
	}
	ids, err := resume(ctx, c.client, c.layout, p, of)
	if err != nil {
		return nil, err
	}
	c.notifyParkResolved(p, of.holder)
	return ids, nil
}

// DropParked 业务作用: 以当前 owner 凭据丢弃隔离正文并保留终态标记。
// 参数说明:
//   - ctx: 管理操作期限。
//   - p: 隔离消息所在分区。
//
// 返回: 成功返回 nil；失权或持久转换失败返回错误，不据未知结果删除本地责任。
func (c *PollCoordinator) DropParked(ctx context.Context, p uint32) error {
	of, err := c.requireOwnerDirect(ctx, p)
	if err != nil {
		return err
	}
	if err := dropParked(ctx, c.client, c.layout, p, of); err != nil {
		return err
	}
	c.notifyParkResolved(p, of.holder)
	return nil
}

// DlqParked 业务作用: 以当前 owner 凭据将隔离消息推进到死信流。
// 参数说明:
//   - ctx: 管理操作期限。
//   - p: 隔离消息所在分区。
//
// 返回: 成功返回死信消息 ID；不确定结果返回错误，后续应沿原操作状态恢复。
func (c *PollCoordinator) DlqParked(ctx context.Context, p uint32) ([]string, error) {
	of, err := c.requireOwnerDirect(ctx, p)
	if err != nil {
		return nil, err
	}
	ids, err := dlqFromParked(ctx, c.client, c.layout, p, of)
	if err != nil {
		return nil, err
	}
	c.notifyParkResolved(p, of.holder)
	return ids, nil
}

// ParkedID 业务作用: 读取分区的隔离状态以供管理操作定位。
// 参数说明:
//   - ctx: 查询期限。
//   - p: 目标分区。
//
// 返回: 无隔离状态返回 nil，存在时返回其身份；损坏或查询失败返回错误。
func (c *PollCoordinator) ParkedID(ctx context.Context, p uint32) (*string, error) {
	return parkedID(ctx, c.client, c.layout, p)
}

// ForceRepublish 业务作用: 在管理方接受重复和变序后推进不确定重发状态。
// 参数说明:
//   - ctx: 管理操作期限。
//   - p: 需要处理的分区。
//
// 返回: 状态允许且权威有效时返回重发 ID；其它状态或失权拒绝执行。
func (c *PollCoordinator) ForceRepublish(ctx context.Context, p uint32) ([]string, error) {
	of, err := c.requireOwnerDirect(ctx, p)
	if err != nil {
		return nil, err
	}
	ids, err := forceRepublish(ctx, c.client, c.layout, p, of)
	if err != nil {
		return nil, err
	}
	c.notifyParkResolved(p, of.holder)
	return ids, nil
}

// ForceTakeover 业务作用: 在原管理动作已终止的前提下接管卡住的隔离转换。
// 参数说明:
//   - ctx: 管理操作期限。
//   - p: 需要接管的分区。
//
// 返回: 成功返回续作产生的 ID；前置状态或 owner 不符返回错误。
func (c *PollCoordinator) ForceTakeover(ctx context.Context, p uint32) ([]string, error) {
	of, err := c.requireOwnerDirect(ctx, p)
	if err != nil {
		return nil, err
	}
	ids, err := forceTakeover(ctx, c.client, c.layout, p, of)
	if err != nil {
		return nil, err
	}
	c.notifyParkResolved(p, of.holder)
	return ids, nil
}

// notifyParkResolved 业务作用: 将已落盘的隔离转换通知 coordinator，不重新解释远端结果。
// 参数说明:
//   - p: 隔离状态已改变的分区。
//   - holder: 完成远端管理动作时使用的原始任期身份。
//
// 返回: 无返回值；运行时未激活或已关闭通知入口时不再触发消费恢复。
func (c *PollCoordinator) notifyParkResolved(p uint32, holder string) {
	c.lifecycleMu.Lock()
	background := c.bgCtx
	closed := c.closing.Load()
	c.lifecycleMu.Unlock()
	if background == nil || closed {
		return
	}
	select {
	case c.eventCh <- event{
		kind:   evParkResolved,
		p:      p,
		holder: holder,
	}:
	case <-background.Done():
	}
}

// ─── 小工具 ───

// encodeEnvelope 业务作用: 将发布参数编码为共享 Stream 事件信封。
// 参数说明:
//   - topic: 主题原文。
//   - event: 事件名原文。
//   - data: 可序列化正文或原始 JSON。
//
// 返回: 成功返回 JSON 字节；正文不合法或序列化失败返回错误，不发送远端请求。
func encodeEnvelope(topic, event string, data any) ([]byte, error) {
	env := Envelope{
		Topic: topic,
		Event: event,
	}
	switch d := data.(type) {
	case nil:
		// data 省略(omitempty)。
	case json.RawMessage:
		env.Data = d
	case []byte:
		env.Data = json.RawMessage(d)
	default:
		raw, err := json.Marshal(d)
		if err != nil {
			return nil, errCodec("Envelope.data 序列化失败: %v", err)
		}
		env.Data = json.RawMessage(raw)
	}
	body, err := json.Marshal(env)
	if err != nil {
		return nil, errCodec("Envelope 序列化失败: %v", err)
	}
	return body, nil
}
