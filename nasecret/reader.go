package nasecret

import (
	"context"
	"io"
	"reflect"
)

// MaxReadCalls 是单批所有分片共用的实际Read调用硬上限，包含空读和EOF探测。
const MaxReadCalls = 1 << 20

// ReaderOptions 约束宿主借出来源的读取工作，不授予打开、重试或关闭来源的权限。
type ReaderOptions struct {
	// ReadCalls 为0时采用65536；显式值必须在1至1048576之间，对整批分片累计计费。
	ReadCalls int
}

// DecodeReaders 业务作用：依次读完宿主授权的有序分片，再执行同一严格解码并交付私有材料。
// 参数说明：
// - ctx：实际Read前后和解码边界的取消与期限，不能抢占正在阻塞的读取或日志。
// - options：与内存入口相同的身份、编码和最终非空材料预算。
// - sources：最多32个独占借用的读取者，调用期间保持列表稳定，不并发消费或修改；关闭责任仍属宿主。
// - readerOptions：所有分片共用的实际读取次数额度。
// 返回：只有全部来源明确EOF且完整解码成功才交付材料；失败可能已消费来源，不重试、回退、关闭或交付部分结果。
func DecodeReaders(ctx context.Context, options DecodeOptions, sources []io.Reader, readerOptions ReaderOptions) (*SecretBytes, error) {
	body, err := readSecretFragments(ctx, options, sources, readerOptions)
	if err != nil {
		return nil, err
	}
	defer erase(body)
	// 完整读取与正文有效是两个阶段；解码使用同一内存合同，读取缓冲仍由本调用独立清除。
	return DecodeFragments(ctx, options, [][]byte{body})
}

// readSecretFragments 业务作用：在整批预算内拼接完整来源，保留真实读取与终态日志责任并清除失败缓冲。
// 参数说明：
// - ctx：调用方的取消与期限，不调用任何隐式关闭策略。
// - options：固定身份、编码及结果预算，用于推导整批编码输入上限。
// - sources：宿主借出的有序分片，nil或typed nil会在任何实际读取之前拒绝。
// - readerOptions：整批实际Read次数的有限额度。
// 返回：完整拼接的自有字节；失败或异常不交付缓冲，原panic/Goexit保持语义。
func readSecretFragments(ctx context.Context, options DecodeOptions, sources []io.Reader, readerOptions ReaderOptions) (result []byte, err error) {
	var body, scratch []byte
	calls := 0
	normal, delivered := false, false
	defer func() {
		erase(scratch)
		if !normal || err != nil {
			erase(body)
			body = nil
		}
		defer func() {
			if !delivered {
				erase(body)
			}
		}()
		observeSecretRead(calls, len(body), err, normal)
		delivered = normal && err == nil
	}()
	if ctx == nil {
		normal = true
		return nil, secretError(options.ID, InvalidContext)
	}
	if err := ctx.Err(); err != nil {
		normal = true
		return nil, err
	}
	limit, err := inputLimit(options, len(sources))
	if err != nil {
		normal = true
		return nil, err
	}
	if len(sources) == 0 {
		normal = true
		return nil, secretError(options.ID, NoFragments)
	}
	if readerOptions.ReadCalls == 0 {
		readerOptions.ReadCalls = 65536
	}
	if readerOptions.ReadCalls < 1 || readerOptions.ReadCalls > MaxReadCalls {
		normal = true
		return nil, secretError(options.ID, InvalidLimit)
	}
	for _, source := range sources {
		if source == nil || nilSecretReader(source) {
			normal = true
			return nil, secretError(options.ID, InvalidReader)
		}
	}
	scratch = make([]byte, min(32<<10, limit+1))
	for _, source := range sources {
		if err := readSecretFragment(ctx, source, options.ID, limit, readerOptions.ReadCalls, scratch, &body, &calls); err != nil {
			normal = true
			return nil, err
		}
	}
	normal = true
	return body, nil
}

// readSecretFragment 业务作用：用剩余整批预算读取一份完整分片，EOF证据之前不视为来源已完成。
// 参数说明：
// - ctx：每次Read前后复核的取消与期限。
// - source：已验证非nil的宿主读取者，不取得关闭权。
// - id：已经验证的材料关联身份，仅用于显式错误身份读取。
// - limit：完整编码输入字节预算。
// - maxCalls：整批实际Read的最大次数。
// - scratch：当前调用独占的有限读取缓冲，使用结束由外层清除。
// - body：已经拼接的私有前缀，每次扩容前检查剩余额度。
// - calls：所有分片共用的实际Read责任计数，在进入外部读取之前递增。
// 返回：明确EOF才成功；超限、异常长度、非EOF错误或100次无进展拒绝，取消不分离正在执行的Read。
func readSecretFragment(ctx context.Context, source io.Reader, id string, limit, maxCalls int, scratch []byte, body *[]byte, calls *int) error {
	empty := 0
	for {
		// 取消后不再进入下一次外部读取；已经进入Read的责任仍保留到它真实返回。
		if err := ctx.Err(); err != nil {
			return err
		}
		if *calls >= maxCalls {
			return secretError(id, ReadLimit)
		}
		remaining := limit - len(*body)
		amount := min(len(scratch), remaining+1)
		*calls += 1
		n, readErr := source.Read(scratch[:amount])
		if n < 0 || n > amount {
			return secretError(id, Unreadable)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		// 容量恰好耗尽后仍读最多一字节判定EOF，超出的字节绝不进入拼接正文。
		if n > remaining {
			return secretError(id, InputTooLarge)
		}
		if readErr != nil && readErr != io.EOF {
			return secretError(id, Unreadable)
		}
		if n > 0 {
			empty = 0
			*body = appendSecretBytes(*body, scratch[:n], limit)
		} else {
			empty++
		}
		if readErr == io.EOF {
			return nil
		}
		if empty >= 100 {
			return secretError(id, Unreadable)
		}
	}
}

// nilSecretReader 业务作用：在执行来源代码前拒绝接口内部的nil引用，避免部分消费后才发现声明缺失。
// 参数说明：
// - source：接口本身已经确认非nil的读取者。
// 返回：可为nil的引用类型实际为nil时成立，不调用来源方法。
func nilSecretReader(source io.Reader) bool {
	value := reflect.ValueOf(source)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return value.IsNil()
	default:
		return false
	}
}

// appendSecretBytes 业务作用：在整批容量内扩容拼接存储，并及时清除替换下来的敏感前缀。
// 参数说明：
// - body：本调用独占的完整分配，容量尾部同样归本调用。
// - next：已通过剩余长度门禁的独立读取片段，不与body重叠。
// - limit：正的整批编码输入上限，不超过由材料规格推导的硬上限。
// 返回：新前缀的容量不超过limit；扩容时复制后清除旧存储，旧新分配可短暂同时存在。
func appendSecretBytes(body, next []byte, limit int) []byte {
	required := len(body) + len(next)
	if required > cap(body) {
		capacity := min(limit, max(required, cap(body)*2))
		grown := make([]byte, len(body), capacity)
		copy(grown, body)
		erase(body)
		body = grown
	}
	return append(body, next...)
}
