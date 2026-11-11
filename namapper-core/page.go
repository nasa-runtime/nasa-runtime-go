// Package namapper_core 提供受检分页、借用批次、结构化SQL、动态片段、白名单排序、有界缓存身份、强类型codec、静态方法目录和逻辑调用观测，不拥有数据库连接或事务。
package namapper_core

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"math"
	"strconv"
)

const DefaultMaxPageSize uint64 = 1000
const MaxPageJSONBytes = 256

var ErrPageInvalid = errors.New("namapper: invalid page request")
var ErrPageOverflow = errors.New("namapper: page binding overflow")
var ErrPageSizeExceeded = errors.New("namapper: page size exceeds maximum")

type PageRequestValues struct {
	Limit  int64 `json:"limit"`
	Offset int64 `json:"offset"`
}

type PageRequest struct {
	limit  int64
	offset int64
}

// NewPageRequest 业务作用：把从一开始的业务页码转换为默认页大小上限内的数据库绑定值。
// 参数说明：
// - pageNo：大于零的页码。
// - pageSize：大于零且不超过DefaultMaxPageSize的单页条数。
// 返回：经过乘法和有符号范围检查的分页；非法、超限或溢出返回稳定错误，不截断输入。
func NewPageRequest(pageNo, pageSize uint64) (PageRequest, error) {
	return NewPageRequestWithMaxPageSize(pageNo, pageSize, DefaultMaxPageSize)
}

// NewPageRequestWithMaxPageSize 业务作用：按宿主明确的单页上限计算可直接绑定的分页边界。
// 参数说明：
// - pageNo：从一开始的业务页码。
// - pageSize：正的单页条数。
// - maximum：业务允许的正上限，不强加默认上限。
// 返回：limit和offset均可表示为int64时成功；计算溢出拒绝，不能环绕到另一页。
func NewPageRequestWithMaxPageSize(pageNo, pageSize, maximum uint64) (PageRequest, error) {
	if pageNo == 0 || pageSize == 0 || maximum == 0 {
		return PageRequest{}, ErrPageInvalid
	}
	if pageSize > maximum {
		return PageRequest{}, ErrPageSizeExceeded
	}
	if pageNo-1 > math.MaxUint64/pageSize {
		return PageRequest{}, ErrPageOverflow
	}
	return PageFromOffsetLimit((pageNo-1)*pageSize, pageSize)
}

// PageFromOffsetLimit 业务作用：将已计算的偏移和条数收紧到数据库有符号绑定范围。
// 参数说明：
// - offset：非负偏移量。
// - limit：正的读取条数，不在此处应用默认页大小策略。
// 返回：两值不超过int64最大值且limit大于零才成功，不隐式裁剪。
func PageFromOffsetLimit(offset, limit uint64) (PageRequest, error) {
	if offset > math.MaxInt64 || limit > math.MaxInt64 {
		return PageRequest{}, ErrPageOverflow
	}
	return PageFromValues(PageRequestValues{
		Limit:  int64(limit),
		Offset: int64(offset),
	})
}

// PageFromValues 业务作用：验证外部有符号绑定材料，防止负偏移或非正条数改变查询边界。
// 参数说明：
// - values：可能来自业务计算或外部解码的原limit和offset。
// 返回：正limit和非负offset的独立值；非法返回零值与ErrPageInvalid，不应用默认上限。
func PageFromValues(values PageRequestValues) (PageRequest, error) {
	page := PageRequest{
		limit:  values.Limit,
		offset: values.Offset,
	}
	if err := page.Validate(); err != nil {
		return PageRequest{}, err
	}
	return page, nil
}

// Validate 业务作用：在绑定前确认分页基本不变量，拒绝零值或无效外部状态。
// 参数说明: 无。
// 返回：正limit和非负offset时nil；不替宿主选择最大页大小。
func (p PageRequest) Validate() error {
	if p.limit <= 0 || p.offset < 0 {
		return ErrPageInvalid
	}
	return nil
}

// ValidateWithMaxPageSize 业务作用：在业务输入边界对已有分页施加宿主自己的单页读取上限。
// 参数说明：
// - maximum：必须大于零的单页条数上限。
// 返回：基本不变量与明确上限均成立才nil，不修改原值。
func (p PageRequest) ValidateWithMaxPageSize(maximum uint64) error {
	if err := p.Validate(); err != nil {
		return err
	}
	if maximum == 0 {
		return ErrPageInvalid
	}
	if uint64(p.limit) > maximum {
		return ErrPageSizeExceeded
	}
	return nil
}

// Values 业务作用：向数据库adapter交付已经核验的独立绑定材料，避免观察者改变原分页。
// 参数说明: 无。
// 返回：有效时为原limit和offset副本；零值或非法状态拒绝，不把空分页当作无限读取。
func (p PageRequest) Values() (PageRequestValues, error) {
	if err := p.Validate(); err != nil {
		return PageRequestValues{}, err
	}
	return PageRequestValues{
		Limit:  p.limit,
		Offset: p.offset,
	}, nil
}

// WithOffsetLimit 业务作用：一次计算新的分页值，失败不留下部分改变的读取边界。
// 参数说明：
// - offset：新的非负偏移量。
// - limit：新的正读取条数。
// 返回：新的独立分页或稳定错误；原值始终不变，可用于显式整体替换。
func (p PageRequest) WithOffsetLimit(offset, limit uint64) (PageRequest, error) {
	return PageFromOffsetLimit(offset, limit)
}

// MarshalJSON 业务作用：按limit和offset输出有效分页，禁止把未验证零值序列化成可执行材料。
// 参数说明: 无。
// 返回：合法绑定对象或ErrPageInvalid；不改变原值。
func (p PageRequest) MarshalJSON() ([]byte, error) {
	values, err := p.Values()
	if err != nil {
		return nil, err
	}
	return json.Marshal(values)
}

// UnmarshalJSON 业务作用：对有界外部分页对象整体校验后发布，拒绝歧义字段或部分更新。
// 参数说明：
// - body：最多MaxPageJSONBytes，必须恰有limit和offset两个整数字段。
// 返回：合法时整体替换接收值；空值、重复、未知、缺失、非整数或溢出拒绝，旧分页不变。
func (p *PageRequest) UnmarshalJSON(body []byte) error {
	if p == nil || len(body) > MaxPageJSONBytes {
		return ErrPageInvalid
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	token, err := decoder.Token()
	if err != nil || token != json.Delim('{') {
		return ErrPageInvalid
	}
	var values PageRequestValues
	var seen uint8
	for decoder.More() {
		key, err := decoder.Token()
		if err != nil {
			return ErrPageInvalid
		}
		var bit uint8
		switch key {
		case "limit":
			bit = 1
		case "offset":
			bit = 2
		default:
			return ErrPageInvalid
		}
		if seen&bit != 0 {
			return ErrPageInvalid
		}
		value, err := decoder.Token()
		if err != nil {
			return ErrPageInvalid
		}
		number, ok := value.(json.Number)
		if !ok || number.String() == "-0" {
			return ErrPageInvalid
		}
		parsed, err := strconv.ParseInt(number.String(), 10, 64)
		if err != nil {
			return ErrPageInvalid
		}
		if bit == 1 {
			values.Limit = parsed
		} else {
			values.Offset = parsed
		}
		seen |= bit
	}
	token, err = decoder.Token()
	if err != nil || token != json.Delim('}') || seen != 3 {
		return ErrPageInvalid
	}
	if _, err = decoder.Token(); err != io.EOF {
		return ErrPageInvalid
	}
	next, err := PageFromValues(values)
	if err != nil {
		return err
	}
	// 候选全部通过后才整体发布；解码失败不能改变已安装的查询边界。
	*p = next
	return nil
}
