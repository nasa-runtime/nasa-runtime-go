package nanacos

import (
	"context"
	"errors"
	"math"
	"slices"
	"sync/atomic"
	"time"
)

// ErrConfigObservationExhausted 表示整组观察序号耗尽，旧序号继续保持唯一。
var ErrConfigObservationExhausted = errors.New("nanacos: configuration observation sequence exhausted")

// ConfigBundleObservation 是最新处理结果。失败时保留最后成功的序号、时间及完整文档。
type ConfigBundleObservation struct {
	Revision    uint64
	LastSuccess time.Time
	Err         error
}

// ConfigBundleWatch 管理同一来源目录的串行整组重拉，使用后不可复制。
type ConfigBundleWatch struct {
	sub      *ConfigChangeSubscription
	cancel   context.CancelFunc
	current  atomic.Pointer[configBundleWatchValue]
	updates  chan struct{}
	refresh  chan struct{}
	done     chan struct{}
	closeErr error
}

type configBundleWatchValue struct {
	observation ConfigBundleObservation
	bundle      ConfigBundle
}

// FetchMany 业务作用：通过同一原生会话按引用顺序读取完整配置组。
// 参数说明：
// - ctx：本轮全部查询与交付的取消和期限。
// - refs：原顺序的配置引用，空白分组沿用会话默认分组。
// 返回：全部读取成立时交付完整组；可选明确缺席跳过，任一失败无部分结果。
func (c *ConfigRPC) FetchMany(ctx context.Context, refs []ConfigRef) (ConfigBundle, error) {
	if c == nil || c.conn == nil {
		return ConfigBundle{}, ErrConfigClient
	}
	if ctx == nil {
		return ConfigBundle{}, ErrConfigRequest
	}
	if cause := ctx.Err(); cause != nil {
		return ConfigBundle{}, errors.Join(ErrConfigRequest, cause)
	}
	if c.ctx.Err() != nil {
		return ConfigBundle{}, ErrConfigRPCClosed
	}
	plan, err := freezeConfigRefs(refs, c.options.Group)
	if err != nil {
		return ConfigBundle{}, err
	}
	return readConfigBundle(ctx, plan, c.FetchOptional)
}

// WatchMany 业务作用：先确认原生订阅，再首拉完整配置组，后续用单个观察者消化合并推送。
// 参数说明：
// - ctx：首拉和后续受管观察的取消上下文；原会话须在观察期间可用。
// - refs：非空有序引用，重复份在组中保留原位置。
// 返回：初始完整组已确认的观察句柄；首拉失败撤销已登记订阅，不交付半成品。
func (c *ConfigRPC) WatchMany(ctx context.Context, refs []ConfigRef) (*ConfigBundleWatch, error) {
	if c == nil || c.conn == nil {
		return nil, ErrConfigClient
	}
	if len(refs) == 0 || len(refs) > configRPCBytes/32 {
		return nil, ErrConfigReference
	}
	plan, err := freezeConfigRefs(refs, c.options.Group)
	if err != nil {
		return nil, err
	}
	sub, err := c.ListenConfigChanges(ctx, plan)
	if err != nil {
		return nil, err
	}
	initial, err := readConfigBundle(ctx, plan, c.FetchOptional)
	if err != nil {
		// 首拉失败不交付观察者，注销使用独立有界期限，原请求取消不能把登记责任遗留给宿主。
		return nil, errors.Join(err, closeBundleSubscription(sub))
	}
	current, cancel := context.WithCancel(ctx)
	watch := &ConfigBundleWatch{
		sub:     sub,
		cancel:  cancel,
		updates: make(chan struct{}, 1),
		refresh: make(chan struct{}, 1),
		done:    make(chan struct{}),
	}
	watch.current.Store(&configBundleWatchValue{
		bundle: initial,
		observation: ConfigBundleObservation{
			Revision:    1,
			LastSuccess: time.Now(),
		},
	})
	go watch.run(current, plan)
	return watch, nil
}

// run 业务作用：串行接收推送、全组重读与发布，迟到或失败的局部材料无法替换最后完整组。
// 参数说明：
// - ctx：本观察者的实际寿命。
// - plan：与远端订阅一致的冻结顺序和缺席策略。
// 返回：取消或会话失效后排干整组读取及订阅撤销，再通知 Close 等待者。
func (w *ConfigBundleWatch) run(ctx context.Context, plan []ConfigRef) {
	defer close(w.done)
	defer w.cancel()
	defer func() {
		w.closeErr = closeBundleSubscription(w.sub)
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case <-w.sub.Done():
			return
		case <-w.sub.Changes():
		case <-w.refresh:
		}
		if ctx.Err() != nil || w.sub.client.ctx.Err() != nil {
			return
		}
		previous := w.current.Load()
		if previous.observation.Revision == math.MaxUint64 {
			w.commitBundle(previous, ConfigBundle{}, ErrConfigObservationExhausted)
			return
		}
		bundle, err := readConfigBundle(ctx, plan, w.sub.client.FetchOptional)
		if ctx.Err() != nil || w.sub.client.ctx.Err() != nil {
			return
		}
		w.commitBundle(previous, bundle, err)
	}
}

// commitBundle 业务作用：在完整读取得到结果后发布观察，错误仅更新最近结果。
// 参数说明：
// - previous：当前仍生效的完整配置和版本。
// - bundle：本次按原顺序独立取得的全部候选。
// - err：本轮整组失败结果。
// 返回：成功推进完整组和序号；失败保留原组，只通知接收者重新读取最新观察。
func (w *ConfigBundleWatch) commitBundle(previous *configBundleWatchValue, bundle ConfigBundle, err error) {
	next := *previous
	next.observation.Err = err
	if err == nil {
		next.bundle = bundle
		next.observation.Revision++
		next.observation.LastSuccess = time.Now()
	}
	// 先发布完整状态再合并通知，慢消费者一次读取即可取得最新结果。
	w.current.Store(&next)
	select {
	case w.updates <- struct{}{}:
	default:
	}
}

// closeBundleSubscription 业务作用：退出从属观察者时独立承担原订阅的撤销责任。
// 参数说明：
// - sub：原会话已确认的订阅。
// 返回：注销结果；若回执不确定，订阅会同步结束原物理会话。
func closeBundleSubscription(sub *ConfigChangeSubscription) error {
	ctx, cancel := context.WithTimeout(context.Background(), sub.client.options.Timeout)
	defer cancel()
	return sub.Close(ctx)
}

// Snapshot 业务作用：一次读取与最新结果关联的最后完整配置，不交付可修改的内部切片。
// 参数说明: 无。
// 返回：按原顺序保留的文档副本与同一状态的观察信息；未初始化句柄返回零值。
func (w *ConfigBundleWatch) Snapshot() (ConfigBundle, ConfigBundleObservation) {
	if w == nil {
		return ConfigBundle{}, ConfigBundleObservation{}
	}
	value := w.current.Load()
	if value == nil {
		return ConfigBundle{}, ConfigBundleObservation{}
	}
	return ConfigBundle{Documents: slices.Clone(value.bundle.Documents)}, value.observation
}

// Updates 业务作用：让消费方等待新整组观察或失败，不为慢接收方积压历史。
// 参数说明: 无。
// 返回：最多保留一个信号的通道；通知后通过 Snapshot 读取最新状态，同时监听 Done。
func (w *ConfigBundleWatch) Updates() <-chan struct{} {
	if w == nil {
		return nil
	}
	return w.updates
}

// RequestRefresh 业务作用：将主动检查交给同一串行观察者，避免补拉结果与旧推送候选按不同次序发布。
// 参数说明: 无。
// 返回：已登记或已有待处理刷新时成功；观察者结束后拒绝。调用不等待实际读取，结果通过 Updates 和 Snapshot 交付。
func (w *ConfigBundleWatch) RequestRefresh() error {
	if w == nil || w.refresh == nil {
		return ErrConfigClient
	}
	select {
	case <-w.done:
		return ErrConfigRPCClosed
	case <-w.sub.Done():
		return ErrConfigRPCClosed
	default:
	}
	select {
	case w.refresh <- struct{}{}:
	default:
	}
	return nil
}

// Done 业务作用：向等待者报告整组读取和原订阅的真实退出。
// 参数说明: 无。
// 返回：全部退役责任结束后关闭的通道，空句柄返回 nil。
func (w *ConfigBundleWatch) Done() <-chan struct{} {
	if w == nil {
		return nil
	}
	return w.done
}

// Close 业务作用：停止新整组读取并等待已经开始的读取和原订阅退役。
// 参数说明：
// - ctx：当前调用等待实际完成的期限，超时后观察者继续负责退役。
// 返回：实际退出后返回注销结果；等待超时可以再次调用取得完成事实。
func (w *ConfigBundleWatch) Close(ctx context.Context) error {
	if w == nil || w.cancel == nil || ctx == nil {
		return ErrConfigClient
	}
	w.cancel()
	select {
	case <-w.done:
		return w.closeErr
	case <-ctx.Done():
		return errors.Join(ErrConfigRequest, ctx.Err())
	}
}
