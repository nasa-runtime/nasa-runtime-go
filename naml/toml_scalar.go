package naml

import (
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"
)

var tomlDecimal = regexp.MustCompile(`^[+-]?(0|[1-9](_?[0-9])*)$`)
var tomlHexadecimal = regexp.MustCompile(`^0x[0-9a-fA-F](_?[0-9a-fA-F])*$`)
var tomlOctal = regexp.MustCompile(`^0o[0-7](_?[0-7])*$`)
var tomlBinary = regexp.MustCompile(`^0b[01](_?[01])*$`)
var tomlFloat = regexp.MustCompile(`^[+-]?(0|[1-9](_?[0-9])*)(\.[0-9](_?[0-9])*([eE][+-]?[0-9](_?[0-9])*)?|[eE][+-]?[0-9](_?[0-9])*)$`)
var tomlDate = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}$`)
var tomlClock = regexp.MustCompile(`^([0-9]{2}):([0-9]{2})(:([0-9]{2})(\.([0-9]+))?)?([Zz]|[+-][0-9]{2}:[0-9]{2})?$`)

// tomlNumber 业务作用：将已计费的 TOML 数字原文转换为精确整数或有限浮点，拒绝后端仅扫描但未验证的字法。
// 参数说明：
// - text：数字 token 原文，包含合法的符号、基数或分隔符。
// - floating：后端识别为浮点时为 true，非有限文本仍拒绝。
// 返回：int64/uint64/float64；非法字法、整数越界或非有限浮点返回 Format。
func tomlNumber(text string, floating bool) (any, error) {
	failure := &ConfigError{kind: Format}
	if floating {
		if !tomlFloat.MatchString(text) {
			return nil, failure
		}
		value, err := strconv.ParseFloat(strings.ReplaceAll(text, "_", ""), 64)
		if err != nil || math.IsInf(value, 0) || math.IsNaN(value) {
			return nil, failure
		}
		return value, nil
	}
	base, prefix := 10, 0
	switch {
	case tomlDecimal.MatchString(text):
	case tomlHexadecimal.MatchString(text):
		base, prefix = 16, 2
	case tomlOctal.MatchString(text):
		base, prefix = 8, 2
	case tomlBinary.MatchString(text):
		base, prefix = 2, 2
	default:
		return nil, failure
	}
	clean := strings.ReplaceAll(text[prefix:], "_", "")
	if strings.HasPrefix(clean, "-") {
		value, err := strconv.ParseInt(clean, base, 64)
		if err != nil {
			return nil, failure
		}
		return value, nil
	}
	value, err := strconv.ParseUint(strings.TrimPrefix(clean, "+"), base, 64)
	if err != nil {
		return nil, failure
	}
	return value, nil
}

// tomlDateTime 业务作用：校验日期时间并保留其本地、偏移、秒省略和小数精度语义，不转换为运行时时区对象。
// 参数说明：
// - text：已计费的日期或时间 token 原文。
// 返回：规范化文本；非法日期、时间或偏移返回 Format，小数最多保留九位且不舍入。
func tomlDateTime(text string) (string, error) {
	failure := &ConfigError{kind: Format}
	date, clock := "", text
	if len(text) >= 10 && text[4] == '-' {
		date = text[:10]
		if !tomlDate.MatchString(date) {
			return "", failure
		}
		year, _ := strconv.Atoi(date[:4])
		month, _ := strconv.Atoi(date[5:7])
		day, _ := strconv.Atoi(date[8:])
		actual := time.Date(year, time.Month(month), day, 0, 0, 0, 0, time.UTC)
		if month < 1 || month > 12 || day < 1 || actual.Year() != year || int(actual.Month()) != month || actual.Day() != day {
			return "", failure
		}
		if len(text) == 10 {
			return date, nil
		}
		if text[10] != 'T' && text[10] != 't' && text[10] != ' ' {
			return "", failure
		}
		clock = text[11:]
	}
	parts := tomlClock.FindStringSubmatch(clock)
	if parts == nil {
		return "", failure
	}
	hour, _ := strconv.Atoi(parts[1])
	minute, _ := strconv.Atoi(parts[2])
	second, _ := strconv.Atoi(parts[4])
	if hour > 23 || minute > 59 || second > 60 || date == "" && parts[7] != "" {
		return "", failure
	}
	output := parts[1] + ":" + parts[2]
	if parts[4] != "" {
		output += ":" + parts[4]
	}
	if parts[6] != "" {
		fraction := parts[6][:min(len(parts[6]), 9)]
		fraction = strings.TrimRight(fraction, "0")
		if fraction == "" {
			fraction = "0"
		}
		output += "." + fraction
	}
	zone := parts[7]
	if len(zone) == 1 {
		output += "Z"
	} else if zone != "" {
		hours, _ := strconv.Atoi(zone[1:3])
		minutes, _ := strconv.Atoi(zone[4:])
		if hours > 23 || minutes > 59 {
			return "", failure
		}
		if hours == 0 && minutes == 0 {
			zone = "+00:00"
		}
		output += zone
	}
	if date != "" {
		output = date + "T" + output
	}
	return output, nil
}
