package napp

import (
	"context"
	"errors"
	"sync/atomic"

	"nasa/nabase/httpclient"
)

var (
	// ErrRESTDefaultUnavailable 表示当前进程没有可读取的明确默认 REST 绑定。
	ErrRESTDefaultUnavailable = errors.New("napp: default REST client unavailable")
	// ErrRESTDefaultOwned 表示默认位置仍由另一正在运行或准备的应用拥有。
	ErrRESTDefaultOwned = errors.New("napp: default REST client already owned")

	processRESTDefault atomic.Pointer[restDefaultRuntime]
)

type restDefaultRuntime struct {
	application *Application
	binding     RESTClientBinding
}

// install 业务作用：在原启动许可内为全进程取得唯一默认 REST 位置。
// 参数说明：
// - ctx：本代启动的取消与期限。
// 返回：成功取得位置或稳定错误。原属主未停止时拒绝替换，失权的启动不能占用位置。
func (r *restDefaultRuntime) install(ctx context.Context) error {
	gate := r.application.gate
	gate.mu.RLock()
	defer gate.mu.RUnlock()
	if gate.closed {
		return ErrClosed
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		current := processRESTDefault.Load()
		if current == nil {
			if processRESTDefault.CompareAndSwap(nil, r) {
				return nil
			}
			continue
		}
		select {
		case <-current.application.Stopping():
			// 旧属主已不可逆关闭业务门禁，可比较身份后交还其位置；旧池仍独立排干。
			current.release()
		default:
			return ErrRESTDefaultOwned
		}
	}
}

// release 业务作用：只归还本次启动取得的默认位置，保留已经安装的后继运行态。
// 参数说明: 无。
// 返回：无返回值；非当前属主调用不改变全局位置。
func (r *restDefaultRuntime) release() {
	processRESTDefault.CompareAndSwap(r, nil)
}

// DefaultRESTClient 业务作用：读取当前进程明确安装且已获业务准入的默认 REST 客户端。
// 参数说明: 无。
// 返回：独立业务句柄；默认未显式安装、应用还在准备或原属主停止时返回错误。
func DefaultRESTClient() (*httpclient.Client, error) {
	current := processRESTDefault.Load()
	if current == nil {
		return nil, ErrRESTDefaultUnavailable
	}
	var result *httpclient.Client
	err := current.application.gate.Admit(func() error {
		if processRESTDefault.Load() != current {
			// 当前读者不能在属主变更后交付旧名字对应的池，已交付句柄另有同代调用准入。
			return ErrRESTDefaultUnavailable
		}
		result = current.binding.Client()
		return nil
	})
	return result, err
}
