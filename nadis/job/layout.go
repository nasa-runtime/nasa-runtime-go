package job

import (
	"context"
	_ "embed"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"nasa/nalog"
)

var (
	ErrLayout         = errors.New("nadis/job: layout declaration rejected")
	ErrLayoutContext  = errors.New("nadis/job: layout call requires a live bounded deadline")
	ErrLayoutMismatch = errors.New("nadis/job: persistent layout mismatch")
	ErrLayoutUnknown  = errors.New("nadis/job: layout confirmation unknown")
)

const MaxLayoutCallTimeout = 30 * time.Second

//go:embed lua/job_layout.lua
var confirmLayoutScript string

var layoutSequence atomic.Uint64

var jobLogger = nalog.For("nadis.job")

type LayoutConfig struct {
	Namespace         string
	ShardCount        uint32
	FanoutBucketCount uint32
	ProtocolVersion   int32
	DispatchGroup     string
	PubSubMode        PubSubMode
}

type LayoutDescription struct {
	Keyspace        KeyspaceConfig
	ProtocolVersion int32
	DispatchGroup   string
	PubSubMode      PubSubMode
	Fingerprint     string
}

type Layout struct {
	state *layoutState
}

type layoutState struct {
	source                  *sourceState
	keyspace                *keyspaceState
	description             LayoutDescription
	marker                  string
	id                      uint64
	unknown                 nalog.EventGate
	mismatch                nalog.EventGate
	busy                    nalog.EventGate
	registration            [5]nalog.EventGate
	registrationBusy        nalog.EventGate
	definitionRead          [5]nalog.EventGate
	definitionReadBusy      nalog.EventGate
	definitionControl       [3][5]nalog.EventGate
	definitionControlBusy   nalog.EventGate
	definitionDeletion      [5]nalog.EventGate
	definitionDeletionBusy  nalog.EventGate
	tombstoneRetirement     [5]nalog.EventGate
	tombstoneRetirementBusy nalog.EventGate
	namespaceState          [2][4]nalog.EventGate
	namespaceBusy           [2]nalog.EventGate
	runRead                 [5]nalog.EventGate
	runReadBusy             nalog.EventGate
	scheduleScan            [5]nalog.EventGate
	scheduleScanBusy        nalog.EventGate
	runDueScan              [2][4]nalog.EventGate
	runDueScanBusy          [2]nalog.EventGate
	fanoutRootRead          [5]nalog.EventGate
	fanoutRootReadBusy      nalog.EventGate
	fanoutShardRead         [6]nalog.EventGate
	fanoutShardReadBusy     nalog.EventGate
	fanoutDueScan           [4]nalog.EventGate
	fanoutDueScanBusy       nalog.EventGate
}

// NewLayout 业务作用：从已登记来源派生不可变共同布局，固定连接、registry marker与七字段指纹，避免调用时改绑source。
// 参数说明：
// - config：显式namespace、分片与桶数量、ProtocolVersion=1、已规范DispatchGroup及已知PubSubMode。
// 返回：待确认的固定布局；零来源或非法声明整体拒绝，不执行Redis操作，不代表布局已经获准启动。
func (s *Source) NewLayout(config LayoutConfig) (*Layout, error) {
	if s == nil || s.state == nil {
		return nil, ErrSource
	}
	mode, err := config.PubSubMode.WireName()
	if err != nil || config.ProtocolVersion != 1 || !canonicalName(config.DispatchGroup) {
		return nil, ErrLayout
	}
	keyspace, err := NewKeyspace(KeyspaceConfig{
		Qualifier:         s.state.qualifier,
		Namespace:         config.Namespace,
		ShardCount:        config.ShardCount,
		FanoutBucketCount: config.FanoutBucketCount,
	})
	if err != nil {
		return nil, ErrLayout
	}
	registry, err := keyspace.Registry()
	if err != nil {
		return nil, ErrLayout
	}
	fingerprint := strings.Join([]string{
		strconv.FormatInt(int64(config.ProtocolVersion), 10),
		keyspace.state.config.Qualifier,
		keyspace.state.config.Namespace,
		strconv.FormatUint(uint64(config.ShardCount), 10),
		strconv.FormatUint(uint64(config.FanoutBucketCount), 10),
		config.DispatchGroup,
		mode,
	}, "|")
	return &Layout{
		state: &layoutState{
			source:   s.state,
			keyspace: keyspace.state,
			description: LayoutDescription{
				Keyspace:        keyspace.state.config,
				ProtocolVersion: config.ProtocolVersion,
				DispatchGroup:   strings.Clone(config.DispatchGroup),
				PubSubMode:      config.PubSubMode,
				Fingerprint:     fingerprint,
			},
			marker: registry.Layout,
			id:     layoutSequence.Add(1),
		},
	}, nil
}

// Keyspace 业务作用：交付绑定原布局身份的键空间引用，后续定义可以使用同一原source与namespace准备声明。
// 参数说明: 无。
// 返回：独立句柄头，内部身份仍是原不可变布局；零布局拒绝，不代表Redis确认或运行授权。
func (l *Layout) Keyspace() (*Keyspace, error) {
	if l == nil || l.state == nil {
		return nil, ErrLayout
	}
	return &Keyspace{
		state: l.state.keyspace,
	}, nil
}

// Description 业务作用：显式交付原布局指纹与配置副本，供应用核对共同持久合同，不暴露连接材料。
// 参数说明: 无。
// 返回：独立描述；空或零布局拒绝，指纹本身不证明已在Redis确认。
func (l *Layout) Description() (LayoutDescription, error) {
	if l == nil || l.state == nil {
		return LayoutDescription{}, ErrLayout
	}
	return l.state.description, nil
}

// Confirm 业务作用：用原共享Lua原子建立或比对固定registry marker，使布局不一致不能被本节点解释为启动许可。
// 参数说明：
// - ctx：存活且剩余期限不超过30秒的本次调用；操作同步返回，调用方须保留来源客户端直到真实返回。
// 返回：实际收到精确OK时成功，精确MISMATCH时拒绝；命令错误、异常或无法解释的回复为Unknown，可能已建立marker。每次实际复验，不缓存成功，不开放业务路由。
func (l *Layout) Confirm(ctx context.Context) (err error) {
	if l == nil || l.state == nil {
		return ErrLayout
	}
	if err := layoutCallContext(ctx); err != nil {
		return err
	}
	state := l.state
	// 共享容量在发命令前取得，不能把另一个同来源布局的在途工作隐匿到独立额度中。
	select {
	case state.source.slots <- struct{}{}:
	default:
		if decision := state.busy.Failure(); decision.Emit {
			jobLogger.Warn("RedisJob layout capacity refused", "source_id", state.source.id, "layout_id", state.id, "operation", "layout_confirm", "reason", "capacity", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return ErrSourceBusy
	}
	// 容量覆盖命令、解析和终态日志的真实退出；其它调用取消等待不代替本次操作完成。
	defer func() {
		<-state.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			err = ErrLayoutUnknown
		}
		state.observe(err)
	}()
	if decision := state.busy.Recovery(); decision.Emit {
		jobLogger.Info("RedisJob layout capacity recovered", "source_id", state.source.id, "layout_id", state.id, "operation", "layout_confirm", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	raw, commandErr := state.source.client.Eval(ctx, confirmLayoutScript, []string{state.marker}, state.description.Fingerprint).Result()
	if commandErr != nil {
		err = ErrLayoutUnknown
	} else {
		err = parseLayoutReply(raw)
	}
	completed = true
	return err
}

// parseLayoutReply 业务作用：只接纳共享Lua的完整封闭回复，未知或畸形材料不能形成布局确认。
// 参数说明：
// - raw：借用客户端实际交付的单条脚本结果，不调用其中任意对象的方法。
// 返回：精确单项OK成功；两项MISMATCH且既有指纹为有界字符串时固定拒绝；其它形状、类型或代码均为Unknown。
func parseLayoutReply(raw any) error {
	values, ok := raw.([]any)
	if !ok || len(values) == 0 {
		return ErrLayoutUnknown
	}
	code, ok := values[0].(string)
	if !ok {
		return ErrLayoutUnknown
	}
	if len(values) == 1 && code == "OK" {
		return nil
	}
	if len(values) == 2 && code == "MISMATCH" {
		if existing, ok := values[1].(string); ok && len(existing) <= 512 {
			return ErrLayoutMismatch
		}
	}
	return ErrLayoutUnknown
}

// layoutCallContext 业务作用：在共享持久操作前限制调用期限，已取消或无界等待不能占用来源容量并发起写入。
// 参数说明：
// - ctx：宿主提供的本次调用上下文。
// 返回：存活且剩余期限最多30秒时成功；空、过期、取消或过长固定拒绝，不执行网络操作。
func layoutCallContext(ctx context.Context) error {
	if ctx == nil {
		return ErrLayoutContext
	}
	deadline, ok := ctx.Deadline()
	remaining := time.Until(deadline)
	if !ok || ctx.Err() != nil || remaining <= 0 || remaining > MaxLayoutCallTimeout {
		return ErrLayoutContext
	}
	return nil
}

// observe 业务作用：在确认事实确定后记录固定来源的成功、拒绝与未知结局，不泄漏marker、指纹、连接或底层错误。
// 参数说明：
// - err：本次实际命令与解析的固定结局，nil表示已收到完整OK。
// 返回：锁外记录有限故障与恢复事件；日志不赋予任何登记或执行权。
func (s *layoutState) observe(err error) {
	if err != nil {
		gate := &s.unknown
		reason := "unknown"
		if err == ErrLayoutMismatch {
			gate, reason = &s.mismatch, "mismatch"
		}
		if decision := gate.Failure(); decision.Emit {
			jobLogger.Error("RedisJob layout confirmation refused", "source_id", s.source.id, "layout_id", s.id, "operation", "layout_confirm", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for _, gate := range []*nalog.EventGate{&s.unknown, &s.mismatch} {
		if decision := gate.Recovery(); decision.Emit {
			jobLogger.Info("RedisJob layout confirmation recovered", "source_id", s.source.id, "layout_id", s.id, "operation", "layout_confirm", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	jobLogger.Info("RedisJob layout confirmed", "source_id", s.source.id, "layout_id", s.id, "operation", "layout_confirm")
}

// String 业务作用：布局默认展示不展开marker、来源或指纹。
// 参数说明: 无。
// 返回：固定摘要。
func (l Layout) String() string {
	return "job.Layout"
}

// GoString 业务作用：详细格式化保持持久布局材料私有。
// 参数说明: 无。
// 返回：固定摘要。
func (l Layout) GoString() string {
	return l.String()
}

// LogValue 业务作用：结构日志不隐式读取布局指纹或客户端。
// 参数说明: 无。
// 返回：固定摘要。
func (l Layout) LogValue() slog.Value {
	return slog.StringValue(l.String())
}
