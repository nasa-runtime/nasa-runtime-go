package napp

import (
	"context"
	"errors"
	"log/slog"

	"nasa/nalog"
	"nasa/naml"
)

var secretDeclarationFaults [2][5]nalog.EventGate

// observeSecretDeclarations 业务作用：记录声明解析与绑定投影的有限拒绝、恢复及真实完成，不输出引用或候选正文。
// 参数说明：
// - stage：固定阶段，零为声明解析，一为绑定投影。
// - success：是否完整得到可交付结果。
// - err：正常返回的失败，未完成且nil表示异常退出。
// 返回：同步输出属于原调用责任；取消INFO、期限或容量WARN、其它拒绝ERROR，成功不表示材料已应用。
func observeSecretDeclarations(stage int, success bool, err error) {
	operation := [2]string{"secret_declarations", "secret_projection"}[stage]
	gates := &secretDeclarationFaults[stage]
	if !success {
		index, reason, level := 4, "abnormal_exit", slog.LevelError
		var configErr *naml.ConfigError
		switch {
		case errors.Is(err, context.Canceled):
			index, reason, level = 0, "canceled", slog.LevelInfo
		case errors.Is(err, context.DeadlineExceeded):
			index, reason, level = 1, "deadline_exceeded", slog.LevelWarn
		case errors.Is(err, ErrSecretDeclarationsLimit), errors.As(err, &configErr) && configErr.Kind() == naml.Limit:
			index, reason, level = 2, "capacity", slog.LevelWarn
		case err != nil:
			index, reason = 3, "invalid"
		}
		if decision := gates[index].Failure(); decision.Emit {
			applicationLogger.Log(context.Background(), level, "secret configuration rejected", "operation", operation+"_reject", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range gates {
		if decision := gates[index].Recovery(); decision.Emit {
			applicationLogger.Info("secret configuration accepted after rejection", "operation", operation+"_recovered", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	applicationLogger.Info("secret configuration completed", "operation", operation+"_complete")
}
