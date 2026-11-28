package napp

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"nasa/naws"
	proto "nasa/naws-proto"
)

// SocketServerResource 是长连接组件登记的发送和监听观察资源。
const SocketServerResource = "server"

// SocketServerOptions 声明一个由应用独占启动和关闭的长连接服务。
type SocketServerOptions struct {
	Name         string       // 组件名称，省略时使用 ws。
	Dependencies []string     // 必须先启动且在网络责任退出后才能关闭的直接依赖。
	Server       *naws.Server // 已完成装配但尚未绑定的服务，移交后由应用独占绑定。
}

// SocketServerAddresses 是实际绑定后的地址快照。使用共享监听时仅有 TCP 地址。
type SocketServerAddresses struct {
	TCP       string
	WebSocket string
}

// SocketServer 是供依赖组件借用的受管资源，仅开放地址观察和应用推送。
type SocketServer interface {
	// Addresses 业务作用：查询已经保留的实际地址，供依赖组件在全局开放前登记入口。
	// 参数说明: 无。
	// 返回：当前 TCP 及独立 WebSocket 地址；没有绑定或应用停止后返回对应生命周期错误。
	Addresses() (SocketServerAddresses, error)
	// Send 业务作用：在应用开放期间接管一次本地及集群的业务推送。
	// 参数说明：
	// - msg：由已获业务授权的调用方构造的完整消息。
	// - mode：本地和集群共用的原生信封模式。
	// 返回：实际尝试的本地队列报告；无业务资格时拒绝且不触及发送器。
	Send(msg *proto.Message, mode proto.Mode) (naws.SendReport, error)
}

type socketServerOwner struct {
	server      *naws.Server
	cluster     socketServerCluster
	health      ReadinessContributor
	healthError error
	application atomic.Pointer[Application]
	running     atomic.Pointer[naws.RunningServer]
	addresses   atomic.Pointer[SocketServerAddresses]
	started     atomic.Bool
	sends       sync.WaitGroup
	done        chan struct{}
}

type socketServerCluster interface {
	// prepare 业务作用：只在组件原作用域取得命名来源。
	// 参数说明：
	// - scope：当前组件的准备作用域。
	// 返回：源句柄准备结果，不开放业务。
	prepare(*Scope) error
	// start 业务作用：准备集群与监听，保留失败时已取得的实际责任。
	// 参数说明：
	// - ctx：原应用的共同启动范围。
	// 返回：本次绑定及可能的原失败。
	start(context.Context) (socketServerBinding, error)
	// healthy 业务作用：观察本次实际集群准备和近期进展。
	// 参数说明: 无。
	// 返回：当前可用证据均有效时为 true。
	healthy() bool
}

type socketServerBinding struct {
	running  *naws.RunningServer
	activate func() error
	drain    func()
}

// NewSocketServerComponent 业务作用：将长连接监听、共享接流门禁及实际关闭责任交给应用管理。
// 参数说明：
// - options：组件名称、直接依赖和已经装配的唯一服务。
// 返回：未启动的组件；服务为空或名称无效时拒绝，构造不占用端口。
func NewSocketServerComponent(options SocketServerOptions) (Component, error) {
	if options.Server == nil {
		return Component{}, ErrResourceInvalid
	}
	owner := &socketServerOwner{server: options.Server}
	return owner.component(options.Name, options.Dependencies)
}

// component 业务作用：把本长连接所有者接入应用的固定启动和排干计划。
// 参数说明：
// - name：组件登记名称，空名称采用 ws。
// - dependencies：保证先准备且延后释放的组件名称。
// 返回：独立生命周期回调及依赖快照，名称不合法时拒绝。
func (o *socketServerOwner) component(name string, dependencies []string) (Component, error) {
	if name == "" {
		name = "ws"
	}
	if !validResourceName(name) {
		return Component{}, ErrResourceInvalid
	}
	o.done = make(chan struct{})
	return Component{
		Name:         name,
		Dependencies: append([]string(nil), dependencies...),
		Prepare:      o.prepare,
		Start:        o.start,
		Drain:        o.drain,
	}, nil
}

// prepare 业务作用：建立原应用资源所有权，让声明了依赖的组件提前取得受管视图。
// 参数说明：
// - ctx：原应用的启动取消范围。
// - scope：当前组件自身的资源登记范围。
// 返回：登记成功，或因取消、作用域错误或组件复用而拒绝。
func (o *socketServerOwner) prepare(ctx context.Context, scope *Scope) error {
	if ctx == nil || !validResourceScope(scope) {
		return ErrResourceInvalid
	}
	app := scope.directory.application
	if app == nil || app.gate != scope.gate || scope.owner.prepareScope != scope {
		return ErrResourceInvalid
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// 单个服务的端口、借用及排干始终属于同一应用，未取得所有权的应用不能复用。
	if !o.application.CompareAndSwap(nil, app) {
		return ErrResourceRegistrationClosed
	}
	if o.cluster != nil {
		if err := o.cluster.prepare(scope); err != nil {
			return err
		}
		health, err := registerSocketHealth(app, scope)
		if err != nil {
			return err
		}
		o.health = health
	}
	return Provide[SocketServer](scope, SocketServerResource, o)
}

// start 业务作用：预留监听并登记实际地址，保持入站业务挂起直到整个应用开放。
// 参数说明：
// - ctx：共享启动取消范围，用于监听绑定和集群准备。
// 返回：完整绑定结果。已取得的内部责任即使绑定失败也由当前应用排干。
func (o *socketServerOwner) start(ctx context.Context) error {
	app := o.application.Load()
	if app == nil {
		return ErrNotReady
	}
	var binding socketServerBinding
	var err error
	if o.cluster == nil {
		binding.running, err = o.server.PrepareSuspended(ctx)
	} else {
		binding, err = o.cluster.start(ctx)
	}
	running := binding.running
	if running != nil {
		// 在返回启动结果前接管已经取得的任务，失败路径与正常关停使用同一排干确认。
		o.running.Store(running)
		if err == nil {
			// 只有完整准备成功的监听才可以用于对外登记，部分启动只保留排干责任。
			addresses := &SocketServerAddresses{TCP: running.LocalAddr.String()}
			if running.WSLocalAddr != nil {
				addresses.WebSocket = running.WSLocalAddr.String()
			}
			o.addresses.Store(addresses)
		}
	}
	if running != nil || binding.drain != nil {
		// 即使没有成功发布监听，已经取得的集群责任仍需实际退出。
		o.started.Store(true)
		go o.run(app, binding)
	}
	return err
}

// run 业务作用：跟随原应用的开放和关停信号，持有网络及发送责任直到实际退出。
// 参数说明：
// - app：唯一拥有本服务的应用。
// - binding：本次监听、集群激活及部分准备时的实际排干责任。
// 返回：无返回值；原网络任务、集群和已受理推送都结束后通知排干。
func (o *socketServerOwner) run(app *Application, binding socketServerBinding) {
	defer close(o.done)
	var monitors sync.WaitGroup
	select {
	case <-app.gate.Activation():
		// 开放信号可能与停止同时到达，只有共享门禁仍有效才允许套接字开始接流。
		err := app.gate.Admit(func() error {
			if binding.activate != nil {
				return binding.activate()
			}
			binding.running.Activate()
			return nil
		})
		if err != nil && !errors.Is(err, ErrClosed) {
			// 集群在应用屏障打开前已失去绑定资格，撤销其它业务避免发布失效监听。
			app.Fail(err)
		}
		if err == nil && o.cluster != nil {
			monitors.Go(func() {
				monitorSocketHealth(app, o.health, o.cluster.healthy, o.healthError)
			})
		}
		<-app.Stopping()
	case <-app.Stopping():
	}
	// 此时全局门禁已经关闭，推送不再登记新责任，可以和网络一起完成实际排干。
	if binding.running != nil {
		_ = binding.running.ShutdownContext(context.Background())
	} else if binding.drain != nil {
		binding.drain()
	}
	// 先撤销物理接流，再等健康探测和诊断退出，观测阻塞不能延迟网络保护。
	monitors.Wait()
	o.sends.Wait()
}

// drain 业务作用：使用应用的剩余等待范围确认原运行任务确实已经退出。
// 参数说明：
// - ctx：应用共享的排干观察范围。
// 返回：已经退出或未取得网络责任时成功，观察超时保留未释放的依赖。
func (o *socketServerOwner) drain(ctx context.Context) error {
	app := o.application.Load()
	if app == nil || !o.started.Load() {
		return nil
	}
	select {
	case <-app.Stopping():
	default:
		// 失败的跨应用复用没有取得原应用的停止资格。
		return nil
	}
	select {
	case <-o.done:
		return nil
	case <-ctx.Done():
		select {
		case <-o.done:
			return nil
		default:
			return ctx.Err()
		}
	}
}

// Addresses 业务作用：提供已保留地址的不可变快照，供依赖组件启动时登记。
// 参数说明: 无。
// 返回：存在的物理监听地址；未绑定或原应用已经撤销使用资格时拒绝。
func (o *socketServerOwner) Addresses() (SocketServerAddresses, error) {
	select {
	case <-o.application.Load().Stopping():
		return SocketServerAddresses{}, ErrClosed
	default:
	}
	addresses := o.addresses.Load()
	if addresses == nil {
		return SocketServerAddresses{}, ErrNotReady
	}
	return *addresses, nil
}

// Send 业务作用：在共享门禁内接管推送责任，在门禁外执行实际消息编码及分发。
// 参数说明：
// - msg：调用方已取得业务权限的完整推送消息。
// - mode：本地会话和集群共用的原生信封模式。
// 返回：本地队列的实际尝试报告；非法输入、启动中或关停时拒绝。
func (o *socketServerOwner) Send(msg *proto.Message, mode proto.Mode) (naws.SendReport, error) {
	var running *naws.RunningServer
	err := o.application.Load().gate.Admit(func() error {
		if msg == nil || mode > proto.BitpackTlv {
			return ErrResourceUseInvalid
		}
		running = o.running.Load()
		if running == nil {
			return ErrNotReady
		}
		// 新推送计入实际责任与全局关停使用同一门禁，编码和业务转换不会持有门禁锁。
		o.sends.Add(1)
		return nil
	})
	if err != nil {
		return naws.SendReport{}, err
	}
	defer o.sends.Done()
	return running.Sender().Send(msg, mode), nil
}
