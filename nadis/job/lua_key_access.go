package job

import (
	"context"
	_ "embed"
	"errors"
	"strings"

	"github.com/redis/go-redis/v9"
)

var (
	ErrLuaKeyPolicy = errors.New("nadis/job: backend Lua policy forbids dynamically selected same-slot keys")
	ErrLuaKeyProbe  = errors.New("nadis/job: Lua key access probe unavailable")
)

//go:embed lua/probe_key_access.lua
var luaKeyAccessScript string

// ProbeLuaKeyAccess 业务作用：在真实来源上区分 Lua 策略拒绝和传输故障，供启动及低层调用者预检。
// 参数说明：
// - ctx：存活且剩余期限最多三十秒的同一探测预算。
// 返回：同槽动态读通过时为 nil。后端明确拒绝策略时为 ErrLuaKeyPolicy，其它执行失败为 ErrLuaKeyProbe。不会写入 Redis 或授予后续执行权。
func (p *RuntimeProfile) ProbeLuaKeyAccess(ctx context.Context) error {
	if p == nil || p.state == nil {
		return ErrRuntimeProfile
	}
	return p.state.probeLuaKeyAccess(ctx)
}

// probeLuaKeyAccess 业务作用：借用原来源额度验证数据面的一次真实 Lua 动态键读取。
// 参数说明：
// - ctx：整个同步探测的原期限。
// 返回：收到该脚本的完整成功回执才为 nil。容量、取消或未知响应不交付验证事实。
func (s *runtimeProfileState) probeLuaKeyAccess(ctx context.Context) error {
	if err := layoutCallContext(ctx); err != nil {
		return err
	}
	source := s.layout.source
	select {
	case source.slots <- struct{}{}:
	default:
		return ErrSourceBusy
	}
	defer func() {
		<-source.slots
	}()
	keys, err := (&Keyspace{state: s.layout.keyspace}).Registry()
	if err != nil {
		return err
	}
	// 两个原布局键同槽。把读取目标放在参数中，实际检验服务端是否允许脚本访问声明之外的键。
	result, err := source.client.Eval(ctx, luaKeyAccessScript, []string{keys.Layout}, keys.RuntimeLayout).Int64()
	if err := layoutCallContext(ctx); err != nil {
		return err
	}
	if rejectsLuaKeyAccess(err) {
		return ErrLuaKeyPolicy
	}
	if err != nil || result != 1 {
		return ErrLuaKeyProbe
	}
	return nil
}

// rejectsLuaKeyAccess 业务作用：只识别后端明确的 Lua 键策略拒绝，保留传输与执行未知的原语义。
// 参数说明：
// - err：当前 Lua 调用返回的原始错误，仅限 Redis 协议错误参与裁决。
// 返回：命中明确的同槽动态键访问拒绝时为 true。不传播后端正文。
func rejectsLuaKeyAccess(err error) bool {
	return redis.HasErrorPrefix(err, "script tried accessing undeclared key") ||
		redis.HasErrorPrefix(err, "Error running script (call to ") &&
			strings.Contains(err.Error(), ": -ERR script tried accessing undeclared key,")
}
