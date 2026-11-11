package naml

import (
	"context"
	"strconv"
	"strings"
	"unicode"
)

// path 业务作用：依据覆盖前的树区分数组索引和映射键，保持同层计划与枚举顺序无关。
// 参数说明：
// - tree：尚未应用任何本轮覆盖的完整树。
// - raw：已计入节点和深度预算的非空字段段列表。
// - report：当前私有工作报告，路径和名称在保存前计费。
// 返回：有类型的路径与规范化身份；非法名称、索引溢出或预算不足拒绝整轮。
func (o *Overlay) path(tree any, raw []string, report *OverlayReport) ([]overlaySegment, string, error) {
	segments := make([]overlaySegment, 0, len(raw))
	path := ""
	parent := tree
	for _, text := range raw {
		// 只有受管Separator划分层级，各段标点保持原键，不能额外创建路径层级。
		if text == "" || !o.allowLiteralKeys && strings.ContainsAny(text, ".[]") || strings.ContainsFunc(text, unicode.IsControl) {
			return nil, "", &ConfigError{kind: Invalid}
		}
		segment := overlaySegment{key: text}
		array, isArray := parent.([]any)
		if o.structured && isArray && decimalIndex(text) {
			index, err := strconv.Atoi(text)
			if err != nil {
				return nil, "", &ConfigError{kind: Invalid}
			}
			segment = overlaySegment{
				index:   index,
				indexed: true,
			}
			path += "[" + strconv.Itoa(index) + "]"
			parent = nil
			if index < len(array) {
				parent = array[index]
			}
		} else {
			path = fieldPath(path, text)
			if mapping, ok := parent.(map[string]any); ok {
				parent = mapping[text]
			} else {
				parent = nil
			}
		}
		if len(path) > 4096 || !mergeCharge(&report.TextBytes, len(text), o.limits.TextBytes) || !mergeCharge(&report.PathBytes, len(path), o.limits.PathBytes) {
			return nil, "", &ConfigError{kind: Limit}
		}
		segments = append(segments, segment)
	}
	return segments, path, nil
}

// decimalIndex 业务作用：只把纯 ASCII 数字作为已有数组的索引候选，禁止符号或其它数字字符。
// 参数说明：
// - text：已经确认非空的路径段。
// 返回：全部字节为0到9时为 true；实际整数范围另行校验。
func decimalIndex(text string) bool {
	for index := range len(text) {
		if text[index] < '0' || text[index] > '9' {
			return false
		}
	}
	return true
}

// value 业务作用：按显式权限解析环境容器，其余值保持字符串，并将结构化成本计入同轮预算。
// 参数说明：
// - ctx：JSON 扫描和节点边界的取消与期限。
// - text：已验证 UTF-8 的环境原值，受快照总字节限制。
// - path：已经预约根节点路径成本的确切目标字段。
// - depth：目标字段在完整配置中的深度。
// - report：包含目标根节点和路径预留的当前累计报告。
// 返回：私有字符串或严格 JSON 容器；内部文本不执行表达式，失败不交付部分值。
func (o *Overlay) value(ctx context.Context, text, path string, depth int, report *OverlayReport) (any, error) {
	trimmed := strings.TrimLeftFunc(text, unicode.IsSpace)
	if !o.structured || trimmed == "" || trimmed[0] != '[' && trimmed[0] != '{' {
		if len(text) > o.limits.StringBytes || !mergeCharge(&report.TextBytes, len(text), o.limits.TextBytes) {
			return nil, &ConfigError{kind: Limit}
		}
		return strings.Clone(text), nil
	}
	limits := o.limits
	// 目标根已在路径计划中预约，解析时复用这一次预留；所有子节点按完整路径和深度继续计费。
	limits.Nodes = limits.Nodes - report.WorkNodes + 1
	limits.TextBytes -= report.TextBytes
	limits.PathBytes = limits.PathBytes - report.PathBytes + len(path)
	value, parsed, err := decodeJSONValue(ctx, []byte(text), DecodeOptions{
		AllowLiteralKeys: o.allowLiteralKeys,
		SourceBytes:      MaxEnvironmentBytes,
		Limits:           limits,
	}, path, depth)
	if err != nil {
		return nil, err
	}
	report.WorkNodes += parsed.Nodes - 1
	report.TextBytes += parsed.TextBytes
	report.PathBytes += parsed.PathBytes - len(path)
	return value, nil
}
