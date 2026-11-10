package nalog

import (
	"encoding/json"
	"errors"
	"strings"
	"time"
)

// Format 选择同一事件的文本或 JSON 表达，不改变过滤、分流及文件关闭责任。
type Format string

const (
	// FormatNasa 使用时间、级别、可选任务栏、logger、行号与正文的文本格式及固定颜色规则。
	FormatNasa Format = "nasa"
	// FormatJSON 输出一行 JSON，属性位于 fields，全部目标禁用 ANSI 着色。
	FormatJSON Format = "json"
)

var ErrInvalidFormat = errors.New("log format must be nasa or json")

// resolveFormat 业务作用：在准备输出前冻结格式选择，拒绝未知值。
// 参数说明：
// - format：配置的格式名称，空白使用 nasa。
// 返回：合法格式或 ErrInvalidFormat，不改变任何运行状态。
func resolveFormat(format Format) (Format, error) {
	switch value := Format(strings.TrimSpace(string(format))); value {
	case "", FormatNasa:
		return FormatNasa, nil
	case FormatJSON:
		return FormatJSON, nil
	default:
		return "", ErrInvalidFormat
	}
}

// renderEvent 业务作用：从已经冻结的字段生成完整单条输出，不执行调用方回调。
// 参数说明：
// - rc：事件元数据及包含属性的文本正文。
// - message：原始消息，与 JSON 属性对象分开保存。
// - fields：经过编码的 JSON 属性对象。
// - pattern：已编译的文本格式。
// - format：本次事件的完整配置快照中的格式选择。
// - color：文本目标的颜色策略，JSON 忽略此开关。
// 返回：可独立投递的完整字节；JSON 固定以一个换行结束，编码失败返回错误。
func renderEvent(rc renderCtx, message string, fields []byte, pattern *CompiledLogPattern, format Format, color bool) ([]byte, error) {
	if format != FormatJSON {
		return []byte(pattern.Render(rc, color)), nil
	}
	event := struct {
		Time    string          `json:"time"`
		Level   string          `json:"level"`
		Logger  string          `json:"logger"`
		Line    int             `json:"line"`
		TaskID  string          `json:"task_id,omitempty"`
		Message string          `json:"message"`
		Fields  json.RawMessage `json:"fields"`
	}{
		Time:    rc.now.Format(time.RFC3339Nano),
		Level:   rc.level.String(),
		Logger:  rc.logger,
		Line:    rc.line,
		TaskID:  rc.taskID,
		Message: message,
		Fields:  fields,
	}
	body, err := json.Marshal(event)
	if err != nil {
		return nil, err
	}
	return append(body, '\n'), nil
}
