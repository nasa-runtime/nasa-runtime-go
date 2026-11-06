package napp

import (
	"context"
	"errors"
	"log/slog"
	"strings"

	"nasa/nalog"
	"nasa/naml"
)

var configSecretDependencyFaults [5]nalog.EventGate

// SecretDependenciesChanged 业务作用：判定同一配置段在新旧视图中是否引用了已变化材料，避免配置文本相同时漏掉资源换代。
// 参数说明：
// - ctx：配置子树复制、材料索引比较与依赖遍历的取消和期限，不抢占同步日志。
// - previous：待比较的有效配置及同代材料绑定，通常是目标最后成功使用的视图；不要求代号相邻或递增。
// - path：两份配置中同一个naml确切子树路径，空串表示根；完整路径始终校验，不因材料相同而跳过。
// 返回：任一子树的字符串值以精确secret://开头且余下ID在新增、移除或正文变化集合内时为true；不比较普通配置差异、不读取材料正文、不授予发布或销毁权。
func (s *ConfigSnapshot) SecretDependenciesChanged(ctx context.Context, previous *ConfigSnapshot, path string) (changed bool, err error) {
	completed := false
	defer func() {
		observeConfigSecretDependencies(completed, err)
	}()
	if ctx == nil || s == nil || previous == nil || s.resolution == nil || previous.resolution == nil || s.version == 0 || previous.version == 0 || s.secrets == nil || previous.secrets == nil {
		return false, ErrConfigSecretBinding
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	// 未绑定或失效不能被解释为没有材料变化，移除全部材料也必须显式绑定同代空集合。
	for _, snapshot := range []*ConfigSnapshot{s, previous} {
		state := snapshot.secrets.Snapshot()
		if state.Destroyed || state.Generation != snapshot.version {
			return false, ErrConfigSecretBinding
		}
	}
	next, _, err := s.resolution.Lookup(ctx, path)
	if err != nil {
		return false, err
	}
	old, _, err := previous.resolution.Lookup(ctx, path)
	if err != nil {
		return false, err
	}
	ids, err := s.secrets.ChangedIDs(ctx, previous.secrets)
	if err != nil {
		return false, err
	}
	changedIDs := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		changedIDs[id] = struct{}{}
	}
	if len(changedIDs) != 0 {
		changed, err = referencesChangedSecret(ctx, next, changedIDs)
		if err != nil {
			return false, err
		}
		if !changed {
			// 旧有效段的依赖也要检查，删除引用不能让仍持有旧材料的资源被视为不受影响。
			changed, err = referencesChangedSecret(ctx, old, changedIDs)
			if err != nil {
				return false, err
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	completed = true
	return changed, nil
}

// referencesChangedSecret 业务作用：只识别已求值配置值中的精确材料引用，不把对象键、普通文本或URI编码变为额外依赖。
// 参数说明：
// - ctx：每个实际访问节点的取消与期限。
// - value：从不可变Resolution复制的有限子树，节点、深度和文本已经受来源预算约束。
// - changed：由两个有效材料快照比较得到的最多2048个合法ID。
// 返回：任意字符串、数组元素或对象值命中即true；不trim、不忽略大小写、不解码、不查询配置或外部来源。
func referencesChangedSecret(ctx context.Context, value any, changed map[string]struct{}) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	switch current := value.(type) {
	case string:
		id, reference := strings.CutPrefix(current, "secret://")
		if reference {
			_, found := changed[id]
			return found, nil
		}
	case []any:
		for _, child := range current {
			found, err := referencesChangedSecret(ctx, child, changed)
			if err != nil || found {
				return found, err
			}
		}
	case map[string]any:
		for _, child := range current {
			found, err := referencesChangedSecret(ctx, child, changed)
			if err != nil || found {
				return found, err
			}
		}
	}
	return false, nil
}

// observeConfigSecretDependencies 业务作用：以有限来源记录材料依赖比较失败与恢复，不把配置路径、引用或摘要写入日志。
// 参数说明：
// - completed：完整比较正常结束，true或false的依赖结论均为成功。
// - err：固定错误或context身份；未完成且nil表示异常退出。
// 返回：取消INFO、期限/容量WARN、其它失败ERROR，恢复INFO；正常比较不逐次输出，不执行应用动作。
func observeConfigSecretDependencies(completed bool, err error) {
	if !completed {
		index, reason, level := 4, "abnormal_exit", slog.LevelError
		var configErr *naml.ConfigError
		switch {
		case errors.Is(err, context.Canceled):
			index, reason, level = 0, "canceled", slog.LevelInfo
		case errors.Is(err, context.DeadlineExceeded):
			index, reason, level = 1, "deadline_exceeded", slog.LevelWarn
		case errors.As(err, &configErr) && configErr.Kind() == naml.Limit:
			index, reason, level = 2, "capacity", slog.LevelWarn
		case err != nil:
			index, reason = 3, "invalid"
		}
		if decision := configSecretDependencyFaults[index].Failure(); decision.Emit {
			applicationLogger.Log(context.Background(), level, "configuration secret dependency rejected", "operation", "config_secret_dependency_reject", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range configSecretDependencyFaults {
		if decision := configSecretDependencyFaults[index].Recovery(); decision.Emit {
			applicationLogger.Info("configuration secret dependency comparison recovered", "operation", "config_secret_dependency_recovered", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
}
