package napp

import (
	"context"
	"time"

	"nasa/naopenapi"
)

const OpenAPIDocumentResource = "openapi_documents"

// OpenAPIDocuments 只允许在原应用准入下同步读取完整文档，不交付原handler、策略修改或组件关闭权。
type OpenAPIDocuments interface {
	// Document 业务作用：在原context和应用准入下生成一次同策略代次文档，实际计算及日志退出前保留责任。
	// 参数说明：
	// - ctx：原取消及期限预算，不得为nil；超时不终止已经运行的同步计算或日志。
	// 返回：完整不可变文档及同帧策略代次；未Ready、停止、取消、实际期限或生成失败无部分交付。
	Document(ctx context.Context) (*naopenapi.Document, uint64, error)
}

type managedOpenAPIDocuments struct {
	owner *authorizationComponent
}

// Document 业务作用：让文档计算与终态日志共用原应用真实责任，交付前再次复验原取消、实际期限及共享停止。
// 参数说明：
// - ctx：原调用预算，外部context错误只归为固定取消或期限类别，不调用其错误方法。
// 返回：完整原文档与策略代次；拒绝始终nil及零代次，实际函数/defer/日志结束前不归还组件责任。
func (r managedOpenAPIDocuments) Document(ctx context.Context) (*naopenapi.Document, uint64, error) {
	if ctx == nil {
		return nil, 0, ErrResourceUseInvalid
	}
	// 在任何Err或日志回调前固定原期限，宿主context后来改变Deadline不能延长本次交付资格。
	deadline, hasDeadline := ctx.Deadline()
	if err := openAPIContext(ctx, deadline, hasDeadline); err != nil {
		return nil, 0, err
	}
	o := r.owner
	if o == nil {
		return nil, 0, ErrNotReady
	}
	if err := o.beginCall(); err != nil {
		return nil, 0, err
	}
	defer o.finishRequest()
	endpoint := o.endpoint.Load()
	if endpoint == nil {
		return nil, 0, ErrNotReady
	}
	document, generation, err := endpoint.catalog.OpenAPIDocument()
	if err != nil {
		return nil, 0, err
	}
	// 原生成及日志实际退出后才裁决交付，观察超时不能成为后台继续计算却已释放依赖的假完成。
	if err := openAPIContext(ctx, deadline, hasDeadline); err != nil {
		return nil, 0, err
	}
	// RequestStop先关闭共享Gate，再异步调用组件停止；迟到文档不能依赖尚未执行的本地停止回调。
	if err := o.gate.Load().Admit(func() error {
		return nil
	}); err != nil {
		return nil, 0, err
	}
	return document, generation, nil
}

// openAPIContext 业务作用：在原文档调用边界检查真实预算，避免延迟取消通知或任意外部错误链改变交付判定。
// 参数说明：
// - ctx：原context，可能只有Deadline而没有定时通知。
// - deadline：本次工作开始前捕获的原期限，不能由后续回调替换。
// - hasDeadline：原context是否声明了该期限。
// 返回：预算仍有效时nil；nil、取消或真实期限固定拒绝，不格式化或检查外部Error/Is/Unwrap。
func openAPIContext(ctx context.Context, deadline time.Time, hasDeadline bool) error {
	if err := ctx.Err(); err != nil {
		if err == context.DeadlineExceeded {
			return context.DeadlineExceeded
		}
		return context.Canceled
	}
	if hasDeadline && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}
