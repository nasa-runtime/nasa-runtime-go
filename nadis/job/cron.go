package job

import (
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/robfig/cron/v3"
)

const (
	MaxCronBytes       = 1024
	CronSemanticsID    = "spring-numeric-intersection"
	cronEndMillis      = int64(4133980800000)
	cronZonedEndMillis = int64(4102444800000)
)

var ErrCron = errors.New("nadis/job: cron declaration rejected")

type cronState struct {
	schedule *cron.SpecSchedule
	location *time.Location
	zone     string
}

// prepareCron 业务作用：在形成共享定义前核对Spring数字六段语法交集，并冻结墙钟字段计划与IANA位置以隔离宿主变化。
// 参数说明：
// - value：最多1024字节的原Cron文本，只裁剪共同ASCII外围空白，内部文本作为原定义摘要材料保留。
// - zone：空值默认UTC；非空Cron接受冻结IANA名称，非Cron不能声明其它时区。
// 返回：空白返回无Cron；合法文本返回原规范声明及私有墙钟计划。字段、预算或语义非法返回固定错误，不创建调度任务。
func prepareCron(value, zone string) (string, *cronState, error) {
	if len(value) > MaxCronBytes {
		return "", nil, ErrCron
	}
	zoneName, location, err := loadCronLocation(zone)
	if err != nil {
		return "", nil, err
	}
	text := strings.Trim(value, " \t\r\n\v\f")
	if text == "" {
		if zoneName != "UTC" {
			return "", nil, ErrCronZone
		}
		return "", nil, nil
	}
	fields := strings.FieldsFunc(text, func(character rune) bool {
		return character == ' '
	})
	if len(fields) != 6 {
		return "", nil, ErrCron
	}
	bounds := [5][2]int{
		{
			0,
			59,
		},
		{
			0,
			59,
		},
		{
			0,
			23,
		},
		{
			1,
			31,
		},
		{
			1,
			12,
		},
	}
	for index, bound := range bounds {
		if !cronNumericField(fields[index], bound[0], bound[1], index == 3) {
			return "", nil, ErrCron
		}
	}
	monthDayAny := fields[3] == "*" || fields[3] == "?"
	weekDayAny := fields[5] == "*" || fields[5] == "?"
	// 日期与星期同时受限会产生AND/OR分歧和稀疏年组合，必须在本地引擎接收声明前拒绝。
	if !monthDayAny && !weekDayAny {
		return "", nil, ErrCron
	}
	if fields[3] == "?" {
		fields[3] = "*"
	}
	if weekDayAny {
		fields[5] = "*"
	} else {
		var selected [7]bool
		for _, field := range strings.Split(fields[5], ",") {
			day, ok := cronOrdinal(field, 0, 7)
			if !ok {
				return "", nil, ErrCron
			}
			selected[day%7] = true
		}
		var days []string
		for day, included := range selected {
			if included {
				days = append(days, strconv.Itoa(day))
			}
		}
		fields[5] = strings.Join(days, ",")
	}
	parser := cron.NewParser(cron.Second | cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)
	parsed, err := parser.Parse(strings.Join(fields, " "))
	if err != nil {
		return "", nil, ErrCron
	}
	schedule, ok := parsed.(*cron.SpecSchedule)
	if !ok {
		return "", nil, ErrCron
	}
	// 字段枚举器固定UTC表示本地墙钟，真实偏移由冻结位置分段映射，不能交由可变Local决定。
	schedule.Location = time.UTC
	return strings.Clone(text), &cronState{
		schedule: schedule,
		location: location,
		zone:     zoneName,
	}, nil
}

// cronNumericField 业务作用：限制Cron前五字段为数字通配、列表、递增范围及共同正步进，排除各引擎扩展。
// 参数说明：
// - field：单个原字段，不允许隐含空项或额外操作符。
// - minimum：包含的最小数字。
// - maximum：包含的最大数字，同时限制原Rust引擎的步进范围。
// - question：仅日字段可用独立问号表示无日约束。
// 返回：语法与共同数值界限成立时true，不形成业务时刻或修改原文本。
func cronNumericField(field string, minimum, maximum int, question bool) bool {
	if field == "?" {
		return question
	}
	if field == "" {
		return false
	}
	for _, character := range field {
		if !(character >= '0' && character <= '9' || strings.ContainsRune("*,-/", character)) {
			return false
		}
	}
	for _, item := range strings.Split(field, ",") {
		parts := strings.Split(item, "/")
		if len(parts) > 2 {
			return false
		}
		if len(parts) == 2 {
			if _, ok := cronOrdinal(parts[1], 1, maximum); !ok {
				return false
			}
		}
		if parts[0] == "*" {
			continue
		}
		rangeParts := strings.Split(parts[0], "-")
		if len(rangeParts) > 2 {
			return false
		}
		start, ok := cronOrdinal(rangeParts[0], minimum, maximum)
		if !ok {
			return false
		}
		if len(rangeParts) == 2 {
			end, ok := cronOrdinal(rangeParts[1], minimum, maximum)
			if !ok || start > end {
				return false
			}
		}
	}
	return true
}

// cronOrdinal 业务作用：解析有界纯十进制Cron数字，拒绝符号、溢出及越界而不向外传播解析原文。
// 参数说明：
// - field：只允许ASCII数字的字段原子。
// - minimum：包含的最小数字。
// - maximum：包含的最大数字。
// 返回：区间内数字和true；任何非数字或越界返回false。
func cronOrdinal(field string, minimum, maximum int) (int, bool) {
	if field == "" {
		return 0, false
	}
	for _, character := range field {
		if character < '0' || character > '9' {
			return 0, false
		}
	}
	value, err := strconv.ParseUint(field, 10, 32)
	if err != nil || value < uint64(minimum) || value > uint64(maximum) {
		return 0, false
	}
	return int(value), true
}

// next 业务作用：在冻结IANA的偏移区间内映射墙钟计划，保留DST gap跳过和overlap两个实例的严格绝对顺序。
// 参数说明：
// - base：UTC定义为1970至2100年，命名时区为1970至2099年内的完整UTC逻辑毫秒，墙钟年份也须处于对应共同域。
// 返回：严格晚于base的下一匹配整秒；空计划、越界、无后继或偏移区间预算耗尽返回ErrScheduleTime和0，不发布score。
func (s *cronState) next(base int64) (int64, error) {
	limit, lastYear := cronEndMillis, 2100
	if s != nil && s.zone != "UTC" {
		// 原命名时区编译规则在2100年不再共同延展，必须在该边界前拒绝计算，不借宿主规则填补。
		limit, lastYear = cronZonedEndMillis, 2099
	}
	// 原Rust引擎的年份集合截止2100，域外不能借本地引擎更宽的日期范围伪装共同后继。
	if s == nil || s.schedule == nil || s.location == nil || base < 0 || base >= limit {
		return 0, ErrScheduleTime
	}
	lower, cursor := base, base
	for interval := 0; interval < 1024; interval++ {
		instant := time.UnixMilli(cursor).In(s.location)
		_, offset := instant.Zone()
		_, end := instant.ZoneBounds()
		wallLower := lower + int64(offset)*1000
		if wallLower < -1 {
			wallLower = -1
		}
		candidate := s.schedule.Next(time.UnixMilli(wallLower).UTC())
		if !candidate.IsZero() {
			result := candidate.UnixMilli() - int64(offset)*1000
			if (end.IsZero() || result < end.UnixMilli()) && candidate.Year() >= 1970 && candidate.Year() <= lastYear && result > base && result >= 0 && result < limit {
				return result, nil
			}
		}
		if end.IsZero() || end.UnixMilli() >= limit || end.UnixMilli() <= cursor {
			return 0, ErrScheduleTime
		}
		// 偏移切换后从边界整秒重新枚举：gap内不存在的墙钟被跳过，overlap的新offset实例仍可命中。
		cursor = end.UnixMilli()
		lower = cursor - 1
	}
	return 0, ErrScheduleTime
}
