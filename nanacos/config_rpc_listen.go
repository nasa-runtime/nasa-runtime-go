package nanacos

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

// ErrConfigListenBusy 表示当前会话仍有一份订阅负责接收和注销配置通知。
var ErrConfigListenBusy = errors.New("nanacos: configuration subscription is active")

// ConfigChangeSubscription 持有同一 Nacos 会话中的有序监听集合及唯一注销责任。
type ConfigChangeSubscription struct {
	client   *ConfigRPC
	records  []configRPCListenContext
	keys     map[configRPCConfigKey]struct{}
	changes  chan struct{}
	done     chan struct{}
	closing  atomic.Bool
	terminal sync.Once
	err      error
}

type configRPCConfigKey struct {
	dataID string
	group  string
}

type configRPCListenContext struct {
	DataID string `json:"dataId"`
	Group  string `json:"group"`
	Tenant string `json:"tenant"`
	MD5    string `json:"md5"`
}

type configRPCListenRequest struct {
	Listen   bool                     `json:"listen"`
	Contexts []configRPCListenContext `json:"configListenContexts"`
	ID       string                   `json:"requestId"`
}

// ListenConfigChanges 业务作用：在原生会话上注册固定范围的远端变化通知，收到整批确认后才交付订阅。
// 参数说明：
// - ctx：注册提交、鉴权和确认的取消及期限；订阅随后由同一会话和 Close 控制。
// - refs：非空的文档引用，空白分组使用会话默认值；同一组内的重复身份只注册一次。
// 返回：独立通知入口；原会话每次只容纳一份订阅，注册回执无法确认时结束会话以退役可能已经登记的监听。
func (c *ConfigRPC) ListenConfigChanges(ctx context.Context, refs []ConfigRef) (*ConfigChangeSubscription, error) {
	if c == nil || c.conn == nil {
		return nil, ErrConfigClient
	}
	if ctx == nil {
		return nil, ErrConfigRequest
	}
	if cause := ctx.Err(); cause != nil {
		return nil, errors.Join(ErrConfigRequest, cause)
	}
	if c.ctx.Err() != nil {
		return nil, ErrConfigRPCClosed
	}
	subscription, err := c.configSubscription(refs)
	if err != nil {
		return nil, err
	}
	// 先保留唯一通知接收者，再提交远端登记，覆盖服务端在确认到达前已经推送的窗口。
	if !c.subscriber.CompareAndSwap(nil, subscription) {
		return nil, ErrConfigListenBusy
	}
	if err := subscription.change(ctx, true); err != nil {
		// 注册结果可能已经写到服务端，关闭原流能解除整批身份，避免半成立的订阅继续留下。
		c.Close()
		subscription.finish(err)
		return nil, err
	}
	if c.ctx.Err() != nil {
		c.Close()
		return nil, ErrConfigRPCClosed
	}
	return subscription, nil
}

// configSubscription 业务作用：在网络访问之前冻结去重后的远端监听目录和精确通知身份。
// 参数说明：
// - refs：宿主按优先级提供的有限源清单；只使用文档和分组身份。
// 返回：独立目录。空清单、无效坐标或必定无法装入 RPC 帧的请求提前拒绝。
func (c *ConfigRPC) configSubscription(refs []ConfigRef) (*ConfigChangeSubscription, error) {
	if len(refs) == 0 || len(refs) > configRPCBytes/32 {
		return nil, ErrConfigReference
	}
	subscription := &ConfigChangeSubscription{
		client:  c,
		records: make([]configRPCListenContext, 0, len(refs)),
		keys:    make(map[configRPCConfigKey]struct{}, len(refs)),
		changes: make(chan struct{}, 1),
		done:    make(chan struct{}),
	}
	for _, ref := range refs {
		group := ref.Group
		if strings.TrimSpace(group) == "" {
			group = c.options.Group
		}
		if !validConfigCoordinate(ref.DataID, 256) || !validConfigCoordinate(group, 128) {
			return nil, ErrConfigReference
		}
		key := configRPCConfigKey{
			dataID: ref.DataID,
			group:  group,
		}
		if _, exists := subscription.keys[key]; exists {
			continue
		}
		subscription.keys[key] = struct{}{}
		subscription.records = append(subscription.records, configRPCListenContext{
			DataID: ref.DataID,
			Group:  group,
			Tenant: c.options.Namespace,
		})
	}
	return subscription, nil
}

// receiveConfigChange 业务作用：按原请求身份应答配置推送，只向同命名空间及原登记文档交付合并信号。
// 参数说明：
// - message：当前物理控制流上已经判定为配置变化的协议消息。
// 返回：完成原请求确认或返回协议、传输错误；通知只触发重读，不交付配置材料。
func (c *ConfigRPC) receiveConfigChange(message *configRPCPayload) error {
	var notice configRPCListenContext
	if err := message.decode("ConfigChangeNotifyRequest", &notice); err != nil {
		return err
	}
	if err := c.ackControl(message, "ConfigChangeNotifyResponse"); err != nil {
		return err
	}
	subscriber := c.subscriber.Load()
	if subscriber == nil || subscriber.closing.Load() ||
		scopeDefault(notice.Tenant, "public") != c.options.Namespace {
		return nil
	}
	key := configRPCConfigKey{
		dataID: notice.DataID,
		group:  notice.Group,
	}
	if _, tracked := subscriber.keys[key]; tracked {
		select {
		case subscriber.changes <- struct{}{}:
		default:
		}
	}
	return nil
}

// change 业务作用：用固定文档集合建立或撤销服务器监听，按完整原生业务回执确认边界。
// 参数说明：
// - ctx：本次操作与令牌取得共用的取消和期限。
// - enabled：true 建立监听，false 撤销原登记项。
// 返回：服务器明确接受批量操作时成功，失败时原会话须解除可能残留的远端监听。
func (s *ConfigChangeSubscription) change(ctx context.Context, enabled bool) error {
	response, err := s.client.invoke(ctx, "ConfigBatchListenRequest", configRPCListenRequest{
		Listen:   enabled,
		Contexts: s.records,
		ID:       strconv.FormatUint(s.client.next.Add(1), 10),
	})
	if err != nil {
		return err
	}
	var status configRPCStatus
	if response.decode("ConfigChangeBatchListenResponse", &status) != nil {
		return ErrConfigResponse
	}
	if status.ErrorCode != nil && (*status.ErrorCode == 401 || *status.ErrorCode == 403) {
		return ErrAuthentication
	}
	if !status.validSuccess() {
		return ErrConfigResponse
	}
	return nil
}

// Changes 业务作用：供宿主等待已登记文档的变化，多个尚未消费的通知合并为一次重读信号。
// 参数说明: 无。
// 返回：至多保留一个信号的通道，与 Done 一同等待以感知真实退役；空句柄返回 nil。
func (s *ConfigChangeSubscription) Changes() <-chan struct{} {
	if s == nil {
		return nil
	}
	return s.changes
}

// Done 业务作用：报告该订阅已确认注销或其原物理会话实际退出。
// 参数说明: 无。
// 返回：退役完成时关闭的通道，空句柄返回 nil。
func (s *ConfigChangeSubscription) Done() <-chan struct{} {
	if s == nil {
		return nil
	}
	return s.done
}

// Close 业务作用：结束通知接收并同步确认本批监听撤销，无法确认时结束原会话。
// 参数说明：
// - ctx：撤销提交或等待其它关闭调用的期限。
// 返回：服务端确认撤销时成功，会话失效或撤销不确定返回错误；并发关闭只发送一次撤销。
func (s *ConfigChangeSubscription) Close(ctx context.Context) error {
	if s == nil || s.client == nil || ctx == nil {
		return ErrConfigClient
	}
	select {
	case <-s.done:
		return s.err
	default:
	}
	if err := ctx.Err(); err != nil {
		return errors.Join(ErrConfigRequest, err)
	}
	if !s.closing.CompareAndSwap(false, true) {
		select {
		case <-s.done:
			return s.err
		case <-ctx.Done():
			return errors.Join(ErrConfigRequest, ctx.Err())
		}
	}
	// 先阻止新通知交付，再请求服务端注销；确认丢失时原控制流退出才算退役。
	if err := s.change(ctx, false); err != nil {
		s.client.Close()
		return err
	}
	s.finish(nil)
	return s.err
}

// finish 业务作用：在已确认注销或原底层退出后唯一提交退役状态，允许后续登记取得原位置。
// 参数说明：
// - err：当前真实退役的结果。
// 返回：记录首次完成的结果并通知等待者，重复结束保持原证据。
func (s *ConfigChangeSubscription) finish(err error) {
	s.terminal.Do(func() {
		s.err = err
		s.client.subscriber.CompareAndSwap(s, nil)
		close(s.done)
	})
}
