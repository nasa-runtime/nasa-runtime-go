package naws

import (
	"context"
	"errors"

	proto "nasa/naws-proto"
)

var (
	errClientContext    = errors.New("ws client: context is required")
	errClientActivation = errors.New("ws client: activation signal is required")
)

type clientRun struct {
	ctx             context.Context
	cancel          context.CancelFunc
	done            chan struct{}
	activation      <-chan struct{}
	localActivation chan struct{}
}

// Connect 业务作用：建立一个独立出站连接所有者，等待首次实际认证。
// 参数说明: 无。
// 返回：原 AUTH_RESP 或连接错误。首连成功后才遵守自动重连设置。
func (c *Client) Connect() (*proto.AuthResponse, error) {
	return c.ConnectContext(context.Background())
}

// ConnectContext 业务作用：在调用方给定范围内完成首连，并由同一代次管理后续收发及重连。
// 参数说明：
// - ctx：首次实际建连和认证范围；成功交付后，连接继续由客户端管理。
// 返回：原认证响应或失败。取消期间不能发布晚到的认证或留下已经放开代次的连接任务。
func (c *Client) ConnectContext(ctx context.Context) (*proto.AuthResponse, error) {
	activation := make(chan struct{})
	close(activation)
	return c.connect(ctx, activation, activation)
}

// ConnectSuspended 业务作用：完成出站认证并保持协议处理，等待宿主单独开放业务收发。
// 参数说明：
// - ctx：首次拨号和认证的共同范围。
// 返回：原确认响应或失败。未激活时拒绝业务发送，早到接收由固定条数及字节额度保护。
func (c *Client) ConnectSuspended(ctx context.Context) (*proto.AuthResponse, error) {
	activation := make(chan struct{})
	return c.connect(ctx, activation, activation)
}

// ConnectOnActivation 业务作用：让多条出站连接与宿主的同一个关闭信号共享唯一业务开放时刻。
// 参数说明：
// - ctx：首连拨号和认证的共同范围。
// - activation：宿主通过关闭来开放业务的通知；不能由单条连接推进。
// 返回：原确认响应或失败。通知前仍处理控制帧，业务帧只按固定容量暂存。
func (c *Client) ConnectOnActivation(ctx context.Context, activation <-chan struct{}) (*proto.AuthResponse, error) {
	if activation == nil {
		return nil, errClientActivation
	}
	return c.connect(ctx, activation, nil)
}

// connect 业务作用：为宿主准备或直接使用保留相互独立的一代网络和接流责任。
// 参数说明：
// - ctx：首连拨号和认证范围。
// - activation：本代出站发送和接收共用的实际开放信号。
// - localActivation：仅本代可以主动关闭的开放信号，借用宿主信号时为空。
// 返回：原认证响应或实际失败。已经失去资格的代次不能发布业务状态。
func (c *Client) connect(ctx context.Context, activation <-chan struct{}, localActivation chan struct{}) (*proto.AuthResponse, error) {
	if ctx == nil {
		return nil, errClientContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.mu.Lock()
	if c.run != nil {
		c.mu.Unlock()
		return nil, ErrClientAlreadyOn
	}
	// 原取消范围和完成通知必须在同一临界区发布，关闭或再次连接都只能作用于确切代次。
	lifetime, cancel := context.WithCancel(context.Background())
	run := &clientRun{
		ctx:             lifetime,
		cancel:          cancel,
		done:            make(chan struct{}),
		activation:      activation,
		localActivation: localActivation,
	}
	c.run = run
	c.activeTasks.Add(1)
	c.mu.Unlock()
	var connection *clientConnection
	transferred := false
	defer func() {
		if !transferred {
			// 首连正文未交付监督任务时，本调用保留实际套接字的收尾责任。
			if connection != nil {
				_ = connection.conn.Close()
			}
			c.releaseRun(run)
		}
	}()
	startup, cancelStartup := context.WithCancel(ctx)
	defer cancelStartup()
	stopWatching := context.AfterFunc(run.ctx, cancelStartup)
	defer stopWatching()
	var response *proto.AuthResponse
	var err error
	response, connection, err = c.establishOnce(startup, run)
	if err == nil && c.publishConnection(startup, run, connection, response) {
		// 首次认证及本代资格都已确认，收发任务的生命不再由启动调用者控制。
		transferred = true
		go c.supervisor(run, connection)
		return response, nil
	}
	if canceled := ctx.Err(); canceled != nil {
		return nil, canceled
	}
	if err == nil {
		err = ErrClientDisconnected
	}
	c.recordConnectFailure(run, err)
	return nil, err
}

// Activate 业务作用：开放当前仍有效的代次，释放受限的早到事件并允许新业务发送。
// 参数说明: 无。
// 返回：自有开放信号且同一代次仍有效时为 true。借用宿主信号、关闭中或没有当前代次时为 false。
func (c *Client) Activate() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	run := c.run
	if run == nil || run.ctx.Err() != nil || run.localActivation == nil {
		// 已失权的代次或单条宿主连接都无权发布开放，避免部分准备完成就越过原屏障。
		return false
	}
	if !run.eventsReady() {
		close(run.localActivation)
	}
	return true
}

// eventsReady 业务作用：使业务发送和接收观察本代同一个开放事实。
// 参数说明: 无。
// 返回：原开放信号已经关闭时为 true；发送资格仍须复验当前物理连接。
func (run *clientRun) eventsReady() bool {
	select {
	case _, open := <-run.activation:
		return !open
	default:
		return false
	}
}

// IsRunning 业务作用：观察当前客户端是否仍由一代连接任务持有。
// 参数说明: 无。
// 返回：首连、活动连接、退避或真实收尾期间均为 true。
func (c *Client) IsRunning() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.run != nil
}

// Close 业务作用：立即撤销当前连接接管和发送权，通知该代开始退出。
// 参数说明: 无。
// 返回：无返回值。已进入的业务回调和网络子任务继续由原代次持有。
func (c *Client) Close() {
	c.requestClose()
}

// requestClose 业务作用：原子撤销确定代次的发送权并中断当前物理网络操作。
// 参数说明: 无。
// 返回：发出关闭信号的确切代次；空客户端无连接任务时返回 nil。
func (c *Client) requestClose() *clientRun {
	c.mu.Lock()
	run := c.run
	if run == nil {
		c.mu.Unlock()
		return nil
	}
	// 先撤发送和新建连资格，再关闭原套接字，避免旧关闭动作切断后继代次。
	run.cancel()
	conn := c.conn
	c.outbox = nil
	c.connected.Store(false)
	c.mu.Unlock()
	if conn != nil {
		_ = conn.Close()
	}
	return run
}

// WaitClosed 业务作用：继续等待当前代次的真实收发和回调退出。
// 参数说明: 无。
// 返回：观察到的原代次全部退出后返回，不会停止或接管后继连接。
func (c *Client) WaitClosed() {
	_ = c.WaitClosedContext(context.Background())
}

// WaitClosedContext 业务作用：在调用范围内观察当前代次的真实排干。
// 参数说明：
// - ctx：观察本次退出的取消范围，取消不会释放原责任。
// 返回：全部退出时成功或本次观察错误。后继代次不进入同一次等待。
func (c *Client) WaitClosedContext(ctx context.Context) error {
	if ctx == nil {
		return errClientContext
	}
	c.mu.Lock()
	run := c.run
	c.mu.Unlock()
	return waitClientRun(ctx, run)
}

// CloseAndWait 业务作用：关闭当前代次并等待其实际释放，以便调用者随后显式重连。
// 参数说明: 无。
// 返回：实际子任务和回调退出后返回，不在等待期间接管其它调用发起的后继代次。
func (c *Client) CloseAndWait() {
	_ = waitClientRun(context.Background(), c.requestClose())
}

// waitClientRun 业务作用：共享同一代次的实际退出证据，无需为每个观察者启动后台任务。
// 参数说明：
// - ctx：本次等待范围。
// - run：已确定的观察代次；无代次时立即完成。
// 返回：实际完成优先于同时可见的等待取消，否则返回当次等待错误。
func waitClientRun(ctx context.Context, run *clientRun) error {
	if run == nil {
		return nil
	}
	select {
	case <-run.done:
		return nil
	case <-ctx.Done():
		select {
		case <-run.done:
			return nil
		default:
			return ctx.Err()
		}
	}
}

// releaseRun 业务作用：完成原代次后在同一门禁内清除原连接状态并允许后续建连。
// 参数说明：
// - run：已经完成全部真实责任的原代次。
// 返回：无返回值。原完成通知与后继代次的准入以同一个锁串行化。
func (c *Client) releaseRun(run *clientRun) {
	run.cancel()
	c.mu.Lock()
	defer c.mu.Unlock()
	// 先确认旧责任完成，再移除旧代次。另一代次不能复用或清除该完成通知。
	c.conn = nil
	c.outbox = nil
	c.sessionID = ""
	c.connected.Store(false)
	c.activeTasks.Add(-1)
	close(run.done)
	c.run = nil
}
