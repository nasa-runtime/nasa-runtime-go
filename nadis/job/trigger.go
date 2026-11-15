package job

import (
	"errors"
	"math"
)

var ErrScheduleTime = errors.New("nadis/job: schedule time rejected")

// NextFireAt 业务作用：按原不可变定义计算下一逻辑调度时刻，固定间隔不随本地观察时间漂移，Cron使用冻结IANA计划。
// 参数说明：
// - logicalFireAt：原权威逻辑时刻，使用完整int64毫秒，不转换为本地时区。
// 返回：固定频率或延迟返回逻辑时刻加间隔，Cron返回共享年份域内下一匹配整秒，手工与定向任务返回0；空定义、溢出或无后继拒绝，不写入调度索引。
func (d *Definition) NextFireAt(logicalFireAt int64) (int64, error) {
	if d == nil || d.state == nil {
		return 0, ErrDefinition
	}
	description := &d.state.description
	switch description.ScheduleType {
	case ScheduleCron:
		return d.state.cron.next(logicalFireAt)
	case ScheduleFixedRate, ScheduleFixedDelay:
		return addScheduleInterval(logicalFireAt, description.IntervalMillis)
	case ScheduleManual, ScheduleFanoutOnly:
		return 0, nil
	default:
		return 0, ErrDefinition
	}
}

// FirstFireAtAfter 业务作用：跨过闲置窗口定位后继逻辑时刻，使固定频率保持原网格、固定延迟以Redis时间重新建立延迟，Cron从较晚基准求匹配。
// 参数说明：
// - logicalFireAt：固定频率的原网格锚点或Cron已知逻辑时刻；固定延迟不以该值重建基准。
// - redisNow：调用方提供的权威Redis毫秒，函数不读取时钟或校验来源。
// 返回：自动调度结果严格晚于redisNow，固定频率至少推进一格，Cron严格晚于两个输入；手工和定向任务返回0。空定义、溢出或Cron无共同后继拒绝，不授予调度权。
func (d *Definition) FirstFireAtAfter(logicalFireAt, redisNow int64) (int64, error) {
	if d == nil || d.state == nil {
		return 0, ErrDefinition
	}
	description := &d.state.description
	switch description.ScheduleType {
	case ScheduleCron:
		return d.state.cron.next(max(logicalFireAt, redisNow))
	case ScheduleFixedRate:
		return fixedGridAfter(logicalFireAt, redisNow, description.IntervalMillis)
	case ScheduleFixedDelay:
		return addScheduleInterval(redisNow, description.IntervalMillis)
	case ScheduleManual, ScheduleFanoutOnly:
		return 0, nil
	default:
		return 0, ErrDefinition
	}
}

// addScheduleInterval 业务作用：在共享有符号毫秒域中推进一个正间隔，避免溢出形成过去或负向调度时刻。
// 参数说明：
// - base：原逻辑时刻或Redis权威时刻。
// - interval：定义内已经核对的正毫秒间隔。
// 返回：精确相加后的int64时刻；间隔不为正或结果不可表示时固定拒绝。
func addScheduleInterval(base, interval int64) (int64, error) {
	// 越界不能发布为看似有效的score，否则调度器可能反复领取过去的逻辑时刻。
	if interval <= 0 || base > math.MaxInt64-interval {
		return 0, ErrScheduleTime
	}
	return base + interval, nil
}

// fixedGridAfter 业务作用：以常量工作量选择原等差网格的下一点，闲置跨度不转化为逐格扫描责任。
// 参数说明：
// - anchor：原逻辑网格锚点。
// - after：必须严格越过的权威时刻。
// - interval：定义内的正毫秒间隔。
// 返回：anchor之后至少一格且严格晚于after的时刻；差、跨度或结果不能用int64表示时固定拒绝。
func fixedGridAfter(anchor, after, interval int64) (int64, error) {
	// 跨语言共同有符号域要求每个中间数可表示，不能让差值环绕后选择错误的过去网格点。
	if interval <= 0 || anchor > 0 && after < math.MinInt64+anchor || anchor < 0 && after > math.MaxInt64+anchor {
		return 0, ErrScheduleTime
	}
	distance := after - anchor
	quotient := distance / interval
	if distance%interval < 0 {
		quotient--
	}
	steps := int64(1)
	if quotient > 0 {
		if quotient == math.MaxInt64 {
			return 0, ErrScheduleTime
		}
		steps = quotient + 1
	}
	// 即使最终相加可能回到数值范围，也不接受共享协议不能表示的正跨度。
	if steps > math.MaxInt64/interval {
		return 0, ErrScheduleTime
	}
	return addScheduleInterval(anchor, steps*interval)
}
