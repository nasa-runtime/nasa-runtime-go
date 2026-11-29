// Package redis 将调度的跨节点触发认领绑定到共享 Redis Hash。
package redis

import (
	"context"
	"errors"
	"reflect"
	"strconv"

	client "github.com/redis/go-redis/v9"

	"nasa/nasched"
)

var (
	ErrFireLog      = errors.New("nasched/redis: invalid fire log")
	ErrInvalidClaim = errors.New("nasched/redis: invalid claim reply")
)

const claimLua = `
local cur = redis.call('HGET', KEYS[1], ARGV[1])
if (not cur) or (tonumber(cur) < tonumber(ARGV[3])) then
  redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
  return 1
end
return 0
`

// FireLog 借用原 Redis 连接，在明确共享的 Hash 上保存任务的触发认领。
type FireLog struct {
	commands client.Cmdable
	key      string
}

var _ nasched.FireLog = (*FireLog)(nil)

// NewFireLog 业务作用：为同一调度域冻结实际 Redis 来源和确切的 Hash 键。
// 参数说明：
// - commands：由宿主保持存活并负责关闭的原 Redis 命令入口。
// - key：参与本调度域的节点共用的原 Redis Hash 键。
// 返回：未进行 Redis I/O 的适配器，未指定命令入口时拒绝。
func NewFireLog(commands client.Cmdable, key string) (*FireLog, error) {
	if !validCommands(commands) {
		return nil, ErrFireLog
	}
	return &FireLog{
		commands: commands,
		key:      key,
	}, nil
}

// validCommands 业务作用：确认传入的是可借用的 Redis 命令入口，避免将空动态值交给后台。
// 参数说明：
// - commands：宿主允许适配器使用的命令对象。
// 返回：接口和动态命令对象均已赋值时为真。
func validCommands(commands client.Cmdable) bool {
	if commands == nil {
		return false
	}
	value := reflect.ValueOf(commands)
	switch value.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan, reflect.Interface:
		return !value.IsNil()
	}
	return true
}

// LastFire 业务作用：读取原 Redis Hash 保存的最后一次确定认领事实。
// 参数说明：
// - ctx：该次读取的取消范围。
// - task：该 Hash 的稳定任务字段名。
// 返回：缺席时存在标志为假；字段不可解析为有符号整数或远端读取失败时返回错误。
func (f *FireLog) LastFire(ctx context.Context, task string) (int64, bool, error) {
	if ctx == nil || f == nil || f.commands == nil {
		return 0, false, ErrFireLog
	}
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	value, err := f.commands.HGet(ctx, f.key, task).Result()
	if errors.Is(err, client.Nil) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	scheduledAtMS, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, false, ErrInvalidClaim
	}
	return scheduledAtMS, true, nil
}

// TryClaimFire 业务作用：用原生 Lua 比较和登记共享触发，防止多个节点同时得到同一拍的确认。
// 参数说明：
// - ctx：该次认领的取消范围。
// - task：该 Hash 的稳定任务字段名。
// - scheduledAtMS：认领成功后写入的名义触发时刻。
// - staleBeforeMS：允许覆盖旧记录的严格下界。
// 返回：原字段已实际登记且取得合法确认时为真。传输失败可能已生效，无有效确认不授予业务。
func (f *FireLog) TryClaimFire(ctx context.Context, task string, scheduledAtMS, staleBeforeMS int64) (bool, error) {
	if ctx == nil || f == nil || f.commands == nil {
		return false, ErrFireLog
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	// 比较与写入在同一次 Redis 执行中完成，不能用本地读出的旧值授权后续写入。
	result, err := f.commands.Eval(ctx, claimLua, []string{f.key}, task,
		strconv.FormatInt(scheduledAtMS, 10), strconv.FormatInt(staleBeforeMS, 10)).Int64()
	if err != nil {
		return false, err
	}
	if result != 0 && result != 1 {
		return false, ErrInvalidClaim
	}
	return result == 1, nil
}
