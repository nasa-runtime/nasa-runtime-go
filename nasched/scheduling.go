// Package nasched 提供本地 cron、固定频率、固定延迟与一次性任务。
// 实例 Scheduler 提供有界受理和关闭观察；包级入口保留独立的兼容调度语义。
package nasched

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Schedule 冻结四种调度配置；注册入口只接受值形式。
type Schedule interface {
	isSchedule()
	validate() error
}

// Cron 使用含秒的 cron 表达式；Expr 为 - 时禁用。
// Zone 为空时使用 UTC，也接受 IANA 名称与固定偏移。
// 受管 Scheduler 在注册时校验；包级入口在启动时校验表达式和时区。
type Cron struct {
	Expr string
	Zone string
}

// FixedRate 按周期尝试触发，慢任务不推迟下一周期。
// MaxInFlight 为零时，受管 Scheduler 使用 Runner 容量，包级入口不设并发上限。
type FixedRate struct {
	Period       time.Duration
	InitialDelay time.Duration
	MaxInFlight  int
}

// FixedDelay 在正文结束后等待 Delay，不重叠执行；结果观察仍可能占用受理容量。
type FixedDelay struct {
	Delay        time.Duration
	InitialDelay time.Duration
}

// OneShot 在初始延迟后最多尝试执行一次。
type OneShot struct {
	Delay time.Duration
}

// isSchedule 业务作用：限定 Cron 为本包可注册的调度种类。
// 参数说明: 无。
// 返回：无返回值，不创建调度工作。
func (Cron) isSchedule() {}

// isSchedule 业务作用：限定 FixedRate 为本包可注册的调度种类。
// 参数说明: 无。
// 返回：无返回值，不创建调度工作。
func (FixedRate) isSchedule() {}

// isSchedule 业务作用：限定 FixedDelay 为本包可注册的调度种类。
// 参数说明: 无。
// 返回：无返回值，不创建调度工作。
func (FixedDelay) isSchedule() {}

// isSchedule 业务作用：限定 OneShot 为本包可注册的调度种类。
// 参数说明: 无。
// 返回：无返回值，不创建调度工作。
func (OneShot) isSchedule() {}

// validate 业务作用：拒绝缺少表达式的 cron 配置，完整解析由对应注册或启动阶段完成。
// 参数说明: 无。
// 返回：表达式非空时成功；不提前启动任务。
func (c Cron) validate() error {
	if c.Expr == "" {
		return errors.New("nasched: cron expression is empty")
	}
	return nil
}

// validate 业务作用：保证固定频率和并发上限可安全用于计时及准入。
// 参数说明: 无。
// 返回：正周期、非负初始延迟和上限时成功，否则拒绝。
func (r FixedRate) validate() error {
	if r.Period <= 0 || r.InitialDelay < 0 || r.MaxInFlight < 0 {
		return errors.New("nasched: invalid fixed rate")
	}
	return nil
}

// validate 业务作用：保证固定延迟计划具有正的重触发间隔。
// 参数说明: 无。
// 返回：正间隔与非负初始延迟时成功，否则拒绝。
func (d FixedDelay) validate() error {
	if d.Delay <= 0 || d.InitialDelay < 0 {
		return errors.New("nasched: invalid fixed delay")
	}
	return nil
}

// validate 业务作用：拒绝负的一次性延迟。
// 参数说明: 无。
// 返回：非负延迟时成功，否则拒绝。
func (o OneShot) validate() error {
	if o.Delay < 0 {
		return errors.New("nasched: negative one-shot delay")
	}
	return nil
}

// Task 是包级调度入口的业务正文；不能接收运行时取消信号，应自行管理外部副作用。
type Task func() error

// loadLocation 业务作用：把配置时区冻结为触发计算使用的时区对象。
// 参数说明：
// - zone：UTC 别名、IANA 名称或带正负号的固定偏移。
// 返回：有效时区；未知名称或非法偏移返回错误，不静默退回本地时区。
func loadLocation(zone string) (*time.Location, error) {
	z := strings.Trim(zone, " \t")
	if z == "" || strings.EqualFold(z, "UTC") || strings.EqualFold(z, "GMT") || z == "Z" {
		return time.UTC, nil
	}
	if strings.Contains(z, "/") {
		location, err := time.LoadLocation(z)
		if err != nil {
			return nil, fmt.Errorf("nasched: invalid IANA zone: %w", err)
		}
		return location, nil
	}
	seconds, ok := parseFixedOffset(z)
	if !ok {
		return nil, errors.New("nasched: invalid fixed zone offset")
	}
	return time.FixedZone(z, seconds), nil
}

// parseFixedOffset 业务作用：解析显式固定时差，避免整数溢出变成合法的错误时区。
// 参数说明：
// - value：可带 GMT/UTC 前缀的正负小时或小时分钟偏移。
// 返回：东偏秒数及有效标记；分钟必须小于六十，小时必须小于二十四。
func parseFixedOffset(value string) (int, bool) {
	body := value
	for _, prefix := range []string{"GMT", "gmt", "UTC", "utc"} {
		if strings.HasPrefix(body, prefix) {
			body = strings.TrimPrefix(body, prefix)
			break
		}
	}
	body = strings.Trim(body, " \t")
	if body == "" {
		return 0, true
	}
	sign := 1
	switch body[0] {
	case '-':
		sign = -1
	case '+':
	default:
		return 0, false
	}
	hour, minute := body[1:], "0"
	if index := strings.IndexByte(hour, ':'); index >= 0 {
		hour, minute = hour[:index], hour[index+1:]
	} else if len(hour) > 2 {
		hour, minute = hour[:len(hour)-2], hour[len(hour)-2:]
	}
	h, hErr := strconv.ParseUint(hour, 10, 8)
	m, mErr := strconv.ParseUint(minute, 10, 8)
	if hErr != nil || mErr != nil || h > 23 || m > 59 {
		return 0, false
	}
	return sign * (int(h)*3600 + int(m)*60), true
}
