package napp

import (
	"context"

	"nasa/natelemetry"
)

// admitOutboundTelemetry 业务作用：以应用同一次准入裁决为受管出站请求借用原代记录器。
// 参数说明：
// - ctx：包含业务上游链路和本次总预算的原调用。
// 返回：可选记录器与归还回调。应用停止时拒绝。遥测未装配或没有上游链路时仅完成原业务准入。
func (a *Application) admitOutboundTelemetry(ctx context.Context) (recorder natelemetry.SpanRecorder, release func(), err error) {
	_, traced := natelemetry.FromContext(ctx)
	err = a.gate.Admit(func() error {
		if !traced {
			return nil
		}
		handle, err := lookupRegisteredInitializerHandle[*Telemetry](a.directory, TelemetryInitializer, telemetryRuntimeResource)
		if err == ErrResourceMissing {
			return nil
		}
		if err != nil {
			return err
		}
		// 关闸前先计入原记录器的实际借用，逆序清理必须等待本次出站跨度交付后才关闭出口。
		if !handle.owner.tryBorrow() {
			return ErrClosed
		}
		recorder, release = handle.value.Recorder(), handle.owner.releaseBorrow
		return nil
	})
	return recorder, release, err
}
