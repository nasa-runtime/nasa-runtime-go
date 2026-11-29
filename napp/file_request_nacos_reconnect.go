package napp

import (
	"context"
	"errors"
	"time"

	"nasa/nanacos"
)

// reconnectNacosWatch 业务作用：旧原生观察流确实失效后，保留最后业务代并用同一授权资料按退避恢复。
// 参数说明: 无。
// 返回：替代物理会话、订阅和首个完整组均成立时为 true；正常停止或观察者无法恢复时为 false。
func (d *FileConfigRequestDriver) reconnectNacosWatch() bool {
	cause := d.watch.Close(d.ctx)
	if !errors.Is(cause, nanacos.ErrConfigRPCClosed) {
		if d.ctx.Err() == nil {
			d.failFileRequestDriver("nacos_watch_stopped")
		}
		return false
	}
	// 断线先报告失效，不发布空配置，也不把原业务视图的可用性当作连接仍健康。
	d.scanFileRequestDriver(nil, cause)
	delay := 100 * time.Millisecond
	const maxDelay = 5 * time.Second
	for !d.fileRequestDriverMustStop() {
		timer := time.NewTimer(delay)
		select {
		case <-d.ctx.Done():
			timer.Stop()
			return false
		case <-timer.C:
		}
		watch, err := d.replaceNacosWatch()
		if err == nil {
			d.watch = watch
			return true
		}
		if d.ctx.Err() != nil {
			return false
		}
		d.scanFileRequestDriver(nil, err)
		if delay < maxDelay {
			delay = min(maxDelay, delay*2)
		}
	}
	return false
}

// replaceNacosWatch 业务作用：核对本地启动权威后，用原连接选项和固定来源目录确认一个新的完整物理观察者。
// 参数说明: 无。
// 返回：首组已读且替代会话已成为应用原生来源；取消、监听不完整或竞争失利会关闭未发布会话。
func (d *FileConfigRequestDriver) replaceNacosWatch() (*nanacos.ConfigBundleWatch, error) {
	source := d.reloader.source
	if _, err := source.prepareCurrent(d.ctx); err != nil {
		return nil, err
	}
	previous := source.nacosRPC.Load()
	select {
	case <-d.ctx.Done():
		return nil, d.ctx.Err()
	case <-previous.Done():
	}
	// 等旧物理连接真正退出后再建立替代身份，旧订阅的存在或仅有握手均不足以授予发布资格。
	current, err := previous.Reopen(d.ctx)
	if err != nil {
		return nil, err
	}
	installed := false
	var watch *nanacos.ConfigBundleWatch
	defer func() {
		if !installed {
			if watch != nil {
				_ = watch.Close(context.Background())
			}
			current.Close()
		}
	}()
	watch, err = current.WatchMany(d.ctx, source.nacosPlan.References())
	if err != nil {
		return nil, err
	}
	if err := d.ctx.Err(); err != nil {
		return nil, err
	}
	// 订阅已确认且首个完整包取得后才发布替代会话，迟到请求不能覆盖已安装的更新身份。
	if !source.nacosRPC.CompareAndSwap(previous, current) {
		return nil, ErrConfigReloadBusy
	}
	d.ownedNacosRPC = current
	installed = true
	return watch, nil
}
