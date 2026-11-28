package napp

import (
	"errors"

	"nasa/naweb"
)

// ErrIdempotencyWebUnavailable 表示声明默认存储时应用未准备受管授权 Web 路由。
var ErrIdempotencyWebUnavailable = errors.New("napp: web default idempotency requires managed authorization routes")

// authorizationIdempotency 业务作用：为同一应用的受管授权 Web 路由取得唯一默认存储位置。
// 参数说明: 无。
// 返回：本目录的同一绑定，可在后续启动阶段安装一次存储。
func (d *directory) authorizationIdempotency() *naweb.IdempotencyBinding {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.webIdempotency == nil {
		d.webIdempotency = &naweb.IdempotencyBinding{}
	}
	return d.webIdempotency
}

// preparedWebIdempotency 业务作用：确认原应用已有 Web 路由准备责任，避免无接入点却声称已安装默认存储。
// 参数说明: 无。
// 返回：已有的同一 Web 绑定，未准备路由时为空。
func (d *directory) preparedWebIdempotency() *naweb.IdempotencyBinding {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.webIdempotency
}
