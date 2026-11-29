package napp

import (
	"context"
	"slices"

	notify "nasa/nanotify-core"
)

// withNotifications 业务作用：在有限任务的依赖图中冻结同代默认通知，在资源准备期交付生产端及真实排干责任。
// 参数说明：
// - components：原有限任务独占的资源组件计划，组件依赖列表仍需复制后扩展。
// - plan：同代通知计划，有限任务没有自定义渠道登记窗口。
// - edges：输入组件已计入的原依赖边数。
// 返回：包含原通知组件的依赖图；非法计划、命名引用和超额依赖在任何资源准备前拒绝。
func (b *Batch) withNotifications(components []Component, plan *NotificationPlan, edges int) ([]Component, error) {
	if plan.state == nil || len(components) >= 1024 {
		return nil, ErrBatchPlan
	}
	for _, reference := range plan.state.fields.References {
		// 有限任务没有 Service 的渠道登记窗口，不能在准备阶段承诺无法解析的命名投递。
		if reference != notify.DefaultProviderID {
			return nil, ErrNotificationProviderReference
		}
	}
	for index, component := range components {
		if component.Name == serviceNotificationsComponent {
			return nil, ErrBatchPlan
		}
		if slices.Contains(component.Dependencies, serviceNotificationsComponent) {
			continue
		}
		if edges == 16384 {
			return nil, ErrBatchPlan
		}
		edges++
		// 让真实通知先于资源准备，后续来源可以绑定同一队列并在退出前维持其依赖。
		components[index].Dependencies = append(slices.Clone(component.Dependencies), serviceNotificationsComponent)
	}
	owner := &serviceNotifications{plan: *plan}
	b.notifications = owner
	return append(components, Component{
		Name:          serviceNotificationsComponent,
		Prepare:       owner.prepareBatchNotifications,
		StopAdmission: owner.stop,
		Drain:         owner.drain,
	}), nil
}

// prepareBatchNotifications 业务作用：有限任务准备时发布同代生产端并立即封口渠道，消费权保留给成功的应用屏障。
// 参数说明：
// - ctx：原启动准备预算。
// - scope：本次有限任务中通知组件的原资源目录。
// 返回：原路由已冻结时成功，发生中断时仍由同一 owner 清除已进入但尚未交付的队列。
func (o *serviceNotifications) prepareBatchNotifications(ctx context.Context, scope *Scope) error {
	if err := o.prepareProducer(ctx, scope); err != nil {
		return err
	}
	return o.prepareDirectory(ctx, scope)
}
