package naws

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"
)

// ErrServerBound 表示当前服务的监听责任已由唯一绑定操作接管。
var ErrServerBound = errors.New("socket server is already bound")

var errBindContext = errors.New("socket bind context is required")

// BindSuspended 业务作用：预留各监听地址并准备集群，等待宿主明确开放业务连接。
// 参数说明：
// - ctx：本次地址绑定及集群准备的取消范围。成功后由运行句柄控制关闭。
// 返回：准备完成后交付尚未接流的运行句柄。准备失败时释放本次端口和已启动的集群设施。
func (s *Server) BindSuspended(ctx context.Context) (*RunningServer, error) {
	running, err := s.PrepareSuspended(ctx)
	if err != nil {
		return nil, err
	}
	return running, nil
}

// PrepareSuspended 业务作用：为拥有完整生命周期的宿主准备监听和集群，并交付已取得的排干责任。
// 参数说明：
// - ctx：地址绑定及集群准备的取消范围。成功后由运行句柄控制关闭。
// 返回：成功时交付尚未接流的服务。启动失败后若已经启动内部任务，同时返回已停止准入且必须排干的句柄。
func (s *Server) PrepareSuspended(ctx context.Context) (*RunningServer, error) {
	if ctx == nil {
		return nil, errBindContext
	}
	if s == nil || s.shared == nil {
		return nil, errors.New("socket server must be built before binding")
	}
	if s.shared.bound.Load() {
		return nil, ErrServerBound
	}
	var listen net.ListenConfig
	tcpLn, err := listen.Listen(ctx, "tcp", s.shared.config.Addr)
	if err != nil {
		return nil, err
	}
	var wsLn net.Listener
	if s.shared.config.WSAddr != "" {
		wsLn, err = listen.Listen(ctx, "tcp", s.shared.config.WSAddr)
		if err != nil {
			// 所有监听地址都必须就位，避免次入口失败时主入口仍对外占用或集群提前接管。
			_ = tcpLn.Close()
			return nil, err
		}
	}
	return s.bindListeners(ctx, tcpLn, wsLn)
}

// BindSuspendedOn 业务作用：接管宿主已经预留的单个 TCP 入口，保持业务接流屏障。
// 参数说明：
// - ctx：本次集群准备的取消范围。成功后由运行句柄控制关闭。
// - listener：独占移交给服务的已绑定 TCP 监听器，即使准备失败也由服务释放。
// 返回：准备完成后交付尚未接流的运行句柄。请求独立 WebSocket 入口时拒绝移交。
func (s *Server) BindSuspendedOn(ctx context.Context, listener *net.TCPListener) (*RunningServer, error) {
	if listener == nil {
		return nil, errors.New("prebound TCP listener is required")
	}
	if ctx == nil {
		_ = listener.Close()
		return nil, errBindContext
	}
	if s.shared.config.WSAddr != "" {
		// 一个移交端口只有一个监听责任，拒绝时也要收回已经移交的端口。
		_ = listener.Close()
		return nil, errors.New("prebound TCP listener cannot have a separate WebSocket address")
	}
	// 移交后接管监听期限，已经关闭的入口不能报告准备成功。
	if err := listener.SetDeadline(time.Time{}); err != nil {
		_ = listener.Close()
		return nil, err
	}
	running, err := s.bindListeners(ctx, listener, nil)
	if err != nil {
		return nil, err
	}
	return running, nil
}

// bindListeners 业务作用：在完整拥有监听端口后取得唯一运行责任并准备集群接入。
// 参数说明：
// - ctx：集群准备及资源交付的取消范围。
// - tcpLn：已经移交的主监听器。
// - wsLn：可选的独立 WebSocket 监听器。
// 返回：成功时运行句柄管理监听任务；失败时释放端口，已取得运行权的句柄保留本次集群排干责任。
func (s *Server) bindListeners(ctx context.Context, tcpLn, wsLn net.Listener) (*RunningServer, error) {
	prepared := false
	defer func() {
		if !prepared {
			_ = tcpLn.Close()
			if wsLn != nil {
				_ = wsLn.Close()
			}
		}
	}()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// 接流屏障和会话目录必须由同一运行句柄持有。并行绑定不能另开入口绕过它。
	if !s.shared.bound.CompareAndSwap(false, true) {
		return nil, ErrServerBound
	}
	running := &RunningServer{
		LocalAddr: tcpLn.Addr(),
		shared:    s.shared,
		admission: make(chan struct{}),
		drained:   make(chan struct{}),
	}
	if wsLn != nil {
		running.WSLocalAddr = wsLn.Addr()
	}
	cluster := s.shared.cluster
	if cluster != nil {
		err := cluster.start(ctx, s.shared.config.ClusterReadyTimeout)
		if err != nil && (!s.shared.config.ClusterDegraded || ctx.Err() != nil) {
			// 持有者没有就绪或准备已被撤销，先关闭本次集群的收发权再返回失败。
			running.Shutdown()
			return running, fmt.Errorf("ws: cluster start failed: %w", err)
		}
	}
	if err := ctx.Err(); err != nil {
		// 即使就绪和取消同时到达，也不能把已取消的端口交给业务激活。
		running.Shutdown()
		return running, err
	}
	if cluster != nil {
		cluster.StartPresence(DefaultNodeTTL / 3)
	}
	s.shared.tasks.Add(1)
	serve := s.shared.acceptLoop
	if s.shared.protocol != nil {
		serve = s.shared.serveProtocolTCP
	} else if s.shared.config.Multiplex {
		serve = s.shared.serveMultiplex
	}
	go running.serveAdmitted(tcpLn, serve)
	if wsLn != nil {
		s.shared.tasks.Add(1)
		serveWS := s.shared.serveWS
		if s.shared.protocol != nil {
			serveWS = s.shared.serveProtocolWS
		}
		go running.serveAdmitted(wsLn, serveWS)
	}
	prepared = true
	return running, nil
}

// Activate 业务作用：由宿主在准备完成后统一开放该实例的所有业务监听。
// 参数说明: 无。
// 返回：无返回值。重复调用安全，已关闭的实例不能重新接流。
func (rs *RunningServer) Activate() {
	if rs.shared.ctx.Err() == nil {
		rs.activate.Do(func() {
			close(rs.admission)
		})
	}
}

// serveAdmitted 业务作用：在网络地址预留后阻止业务协议读写，直到宿主明确放行。
// 参数说明：
// - listener：本任务独占的网络入口，始终由本任务释放。
// - serve：接流以后为此入口运行的协议服务。
// 返回：无返回值。关闭时优先停止接流，已登记任务由正常关停等待回收。
func (rs *RunningServer) serveAdmitted(listener net.Listener, serve func(net.Listener)) {
	defer rs.shared.tasks.Done()
	defer listener.Close()
	select {
	case <-rs.shared.ctx.Done():
		return
	case <-rs.admission:
	}
	// 关闭与放行可能同时到达，关闭时不得开始处理积压的未鉴权连接。
	if rs.shared.ctx.Err() == nil {
		serve(listener)
	}
}
