package nafka

import (
	"context"
	"errors"
	"slices"

	proto "nasa/naws-proto"
)

var (
	ErrConsumerRoute   = errors.New("Kafka consumer record has no registered route")
	ErrConsumerHandler = errors.New("Kafka consumer handler did not complete successfully")
)

type consumerRouteKey struct {
	topic string
	event string
}

type consumerRouteHandler func(context.Context, ConsumerRecord, WireRoute) error

// ConsumerRoute 固定一个业务主题和事件的编码与单条处理函数。
type ConsumerRoute struct {
	key    consumerRouteKey
	handle consumerRouteHandler
}

// NewRawConsumerRoute 业务作用：登记原始字节路由，保留 null 与空正文。
// 参数说明：
// - topic：此处理器负责的 Kafka 主题。
// - event：精确业务事件；空值选择 DEFAULT。
// - handle：处理已确认原始 bytes 的业务函数。
// 返回：可纳入组配置的冻结路由，非法主题、事件或空处理函数返回 ErrConfig。
func NewRawConsumerRoute(topic, event string, handle func(context.Context, ConsumerRecord, []byte) error) (ConsumerRoute, error) {
	if handle == nil {
		return ConsumerRoute{}, ErrConfig
	}
	return newConsumerRoute(topic, event, func(ctx context.Context, record ConsumerRecord, route WireRoute) error {
		payload, err := DecodeRaw(route, record.Value)
		if err != nil {
			return err
		}
		if err := handle(ctx, record, payload); err != nil {
			return ErrConsumerHandler
		}
		return nil
	})
}

// NewJSONConsumerRoute 业务作用：登记使用确切 JSON 业务类型的单条处理路由。
// 参数说明：
// - topic：此处理器负责的 Kafka 主题。
// - event：精确业务事件；空值选择 DEFAULT。
// - handle：处理成功解码后的业务对象。
// 返回：冻结路由，无法验证声明或无处理函数时返回 ErrConfig。
func NewJSONConsumerRoute[T any](topic, event string, handle func(context.Context, ConsumerRecord, T) error) (ConsumerRoute, error) {
	if handle == nil {
		return ConsumerRoute{}, ErrConfig
	}
	return newConsumerRoute(topic, event, func(ctx context.Context, record ConsumerRecord, route WireRoute) error {
		payload, err := DecodeJSON[T](route, record.Value)
		if err != nil {
			return err
		}
		if err := handle(ctx, record, payload); err != nil {
			return ErrConsumerHandler
		}
		return nil
	})
}

// NewProtocolConsumerRoute 业务作用：登记一个按指定 ProtocolBytes 模式解码的类型化处理路由。
// 参数说明：
// - topic：此处理器负责的 Kafka 主题。
// - event：精确业务事件；空值选择 DEFAULT。
// - mode：处理器固定使用的 naws-proto 模式。
// - decode：业务类型解码器。
// - handle：处理已解出的指定类型。
// 返回：冻结路由；未知模式或缺少处理函数时拒绝。
func NewProtocolConsumerRoute[T any](topic, event string, mode proto.Mode, decode func(proto.Mode, []byte) (T, error),
	handle func(context.Context, ConsumerRecord, T) error) (ConsumerRoute, error) {
	if wireModeName(mode) == "" || decode == nil || handle == nil {
		return ConsumerRoute{}, ErrConfig
	}
	return newConsumerRoute(topic, event, func(ctx context.Context, record ConsumerRecord, route WireRoute) error {
		payload, err := DecodeProtocolBytes(route, record.Value, mode, decode)
		if err != nil {
			return err
		}
		if err := handle(ctx, record, payload); err != nil {
			return ErrConsumerHandler
		}
		return nil
	})
}

// newConsumerRoute 业务作用：冻结一个 topic/event 及其处理路径，保持发布和查找使用同一身份规则。
// 参数说明：
// - topic：该处理器的确切主题。
// - event：精确业务事件。
// - handle：已固定编解码的数据面处理入口。
// 返回：可供关闭域内派发的独立路由或 ErrConfig。
func newConsumerRoute(topic, event string, handle consumerRouteHandler) (ConsumerRoute, error) {
	if event == "" {
		event = DefaultEvent
	}
	if !kafkaIdentity(topic, 249) || !validEvent(event) {
		return ConsumerRoute{}, ErrConfig
	}
	return ConsumerRoute{
		key: consumerRouteKey{
			topic: topic,
			event: event,
		},
		handle: handle,
	}, nil
}

// freezeConsumerRoutes 业务作用：在启动组前核对完整路由表，防止同一 Kafka 记录落入多个处理器。
// 参数说明：
// - topics：该组冻结的排序主题范围。
// - routes：当前组声明的全部处理器。
// 返回：按确切 topic/event 的私有索引，重复或越界声明以 ErrConfig 拒绝。
func freezeConsumerRoutes(topics []string, routes []ConsumerRoute) (map[consumerRouteKey]consumerRouteHandler, error) {
	if len(routes) == 0 {
		return nil, nil
	}
	if len(routes) > 4096 {
		return nil, ErrCapacity
	}
	frozen := make(map[consumerRouteKey]consumerRouteHandler, len(routes))
	for _, route := range routes {
		_, allowed := slices.BinarySearch(topics, route.key.topic)
		if !allowed || route.handle == nil || frozen[route.key] != nil {
			return nil, ErrConfig
		}
		frozen[route.key] = route.handle
	}
	return frozen, nil
}

// DispatchNext 业务作用：从实际分配读取一条记录，按冻结路由解码并处理，只有成功且仍有分区权限时确认。
// 参数说明：
// - ctx：当前拉取和处理共用的取消范围。
// 返回：已处理并本地确认的原记录；失败时返回原记录和脱敏分类，交付位置保留未确认。
func (g *ConsumerGroup) DispatchNext(ctx context.Context) (ConsumerRecord, error) {
	if g == nil || g.state == nil {
		return ConsumerRecord{}, ErrClosed
	}
	if ctx == nil {
		return ConsumerRecord{}, ErrConfig
	}
	s := g.state
	if len(s.routes) == 0 {
		return ConsumerRecord{}, ErrConsumerRoute
	}
	if err := s.admitDispatch(ctx); err != nil {
		return ConsumerRecord{}, err
	}
	defer s.finishDispatch()
	record, err := g.Next(ctx)
	if err != nil {
		return ConsumerRecord{}, err
	}
	declaration, err := ParseWireRoute(record.Headers)
	if err != nil {
		return record, err
	}
	handle := s.routes[consumerRouteKey{topic: record.Topic, event: declaration.Event()}]
	if handle == nil {
		return record, ErrConsumerRoute
	}
	assignment, err := s.dispatchAuthority(record)
	if err != nil {
		return record, err
	}
	handlerContext, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(assignment, cancel)
	defer stop()
	if assignment.Err() != nil {
		return record, ErrConsumerAssignment
	}
	if err := ctx.Err(); err != nil {
		return record, err
	}
	err = callConsumerRoute(handlerContext, record, declaration, handle)
	if assignment.Err() != nil {
		return record, ErrConsumerAssignment
	}
	if waiting := ctx.Err(); waiting != nil {
		return record, waiting
	}
	if err != nil {
		return record, err
	}
	return record, g.acknowledge(ctx, record)
}

// admitDispatch 业务作用：在取出记录前预留处理责任，跨分配代次限制仍在运行的业务代码。
// 参数说明：
// - ctx：业务调用的当前等待范围。
// 返回：可以开始派发时成功；关闭或处理量达到上限时拒绝，队列记录仍可继续领取。
func (s *consumerState) admitDispatch(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || s.source.admission.Load() {
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.handling >= s.config.MaxPending {
		return ErrCapacity
	}
	s.handling++
	return nil
}

// finishDispatch 业务作用：业务函数实际返回后归还派发责任，等待中的关闭才可继续。
// 参数说明: 无。
// 返回：无返回值。通知这一代或后续代的等待方可以观察释放。
func (s *consumerState) finishDispatch() {
	s.mu.Lock()
	s.handling--
	s.notify()
	s.mu.Unlock()
}

// dispatchAuthority 业务作用：在执行业务处理前复验原始记录仍属于当前物理分配。
// 参数说明：
// - record：刚由组交付的原样记录。
// 返回：随 Kafka 分配失权而取消的上下文，旧成员、关闭或无凭据的记录一律拒绝。
func (s *consumerState) dispatchAuthority(record ConsumerRecord) (context.Context, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || s.source.admission.Load() {
		return nil, ErrClosed
	}
	if s.assignmentContext == nil || s.currentReceipt(record) == nil {
		return nil, ErrConsumerAssignment
	}
	return s.assignmentContext, nil
}

// revokeDispatch 业务作用：在组锁内先取消旧分配的业务范围，随后才允许新代次路由生效。
// 参数说明: 无。
// 返回：无返回值。旧代次继续运行的处理函数没有确认资格。
func (s *consumerState) revokeDispatch() {
	if s.cancelAssignment != nil {
		// 让正在处理的业务尽快退出；最终确认仍须检查真实代次。
		s.cancelAssignment()
		s.cancelAssignment = nil
		s.assignmentContext = nil
	}
}

// callConsumerRoute 业务作用：把业务 panic 收敛为未成功处理的结果，保留原位点的重投资格。
// 参数说明：
// - ctx：当前来源和分配所允许的处理范围。
// - record：业务元数据及原文。
// - route：已核实的线路声明。
// - handle：冻结的解码及处理入口。
// 返回：业务处理结果或脱敏的 ErrConsumerHandler。
func callConsumerRoute(ctx context.Context, record ConsumerRecord, route WireRoute, handle consumerRouteHandler) (err error) {
	finished := false
	defer func() {
		if !finished {
			recover()
			err = ErrConsumerHandler
		}
	}()
	err = handle(ctx, record, route)
	finished = true
	return err
}
