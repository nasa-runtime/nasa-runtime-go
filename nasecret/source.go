package nasecret

import (
	"context"
	"io"
	"log/slog"
	"os"
)

// Source 声明一份已授权分片，Reader、File与Provider必须恰好选择一个，不隐式取得环境或外部来源权限。
type Source struct {
	// Reader 由宿主独占借用，消费后不重试或回退，本调用不会关闭它；typed nil拒绝。
	Reader io.Reader
	// File 是相对于本次root的规范路径，沿FilePlan的4096字节/累计64KiB合同，实际句柄由本调用关闭。
	File string
	// Provider 是宿主通过固定注册表显式绑定的完整分片来源，不从材料正文决定adapter或key。
	Provider *ProviderFragment
}

// DecodeSources 业务作用：在同一输入与读取预算内依次处理借用Reader、受控文件和固定provider，再一次解码完整材料。
// 参数说明：
// - ctx：声明冻结、实际读取、文件复核及解码边界的取消与期限，不抢占已开始的I/O、关闭或日志。
// - root：文件来源共用的已授权os.Root，只有存在File时才要求非nil；Root始终由宿主保持有效并负责关闭。
// - options：材料身份、一次性拼接后编码和最终字节上限，与DecodeFragments一致。
// - sources：最多32项有序声明，调用期间保持列表与来源稳定；Reader、File、Provider互斥，借用Reader不得被并发消费。
// - readerOptions：全部来源共用的Read次数，零值65536，硬上限1048576；一次完整Provider.Read计一次，其内部I/O由adapter约束。
// 返回：全部Reader EOF、文件复核及Close、provider读取和解码成功后交付独立材料；失败清自有缓冲，不关闭Root或借用来源，不交付部分结果。
func DecodeSources(ctx context.Context, root *os.Root, options DecodeOptions, sources []Source, readerOptions ReaderOptions) (result *SecretBytes, err error) {
	var body, scratch []byte
	calls, files := 0, 0
	normal, delivered := false, false
	defer func() {
		erase(scratch)
		erase(body)
		if (!normal || err != nil) && result != nil {
			result.destroyMaterial()
		}
		defer func() {
			if !delivered && result != nil {
				result.destroyMaterial()
			}
		}()
		observeSecretSources(len(sources), files, calls, err, normal)
		delivered = normal && err == nil && result != nil
	}()
	if ctx == nil {
		normal = true
		return nil, secretError(options.ID, InvalidContext)
	}
	if err := ctx.Err(); err != nil {
		normal = true
		return nil, err
	}
	plan, frozen, err := freezeSecretSources(ctx, root, options, sources, readerOptions)
	if err != nil {
		normal = true
		return nil, err
	}
	scratch = make([]byte, min(32<<10, plan.limit+1))
	for _, source := range frozen {
		if source.Provider != nil {
			err = readProviderFragment(ctx, source.Provider, options.ID, plan.limit, plan.calls, &body, &calls)
		} else if source.File == "" {
			err = readSecretFragment(ctx, source.Reader, options.ID, plan.limit, plan.calls, scratch, &body, &calls)
		} else {
			if err = ctx.Err(); err == nil {
				// 累计Read额度耗尽后连下一份文件都不打开；先前Reader的消耗不能在来源切换时归零。
				if calls >= plan.calls {
					err = secretError(options.ID, ReadLimit)
				} else {
					err = plan.readFile(ctx, source.File, scratch, &body, &calls)
				}
			}
			if err == nil {
				files++
			}
		}
		if err != nil {
			normal = true
			return nil, err
		}
	}
	// 每个拥有的文件已经复核并关闭；统一解码不会遗漏文件责任，也不会把编码片段分别解码再拼接。
	result, err = DecodeFragments(ctx, options, [][]byte{body})
	normal = true
	return result, err
}

// freezeSecretSources 业务作用：在任何来源读取之前整批冻结来源选择、文件路径与共享预算，避免前段消费后才发现非法后段。
// 参数说明：
// - ctx：逐来源元数据检查的取消与期限。
// - root：文件来源共用的宿主根能力，不在此访问或关闭。
// - options：完整材料解码合同，用于推导整批编码输入上限。
// - sources：完整有序来源声明，Reader仅借用，File沿固定根规则，Provider复制已绑定能力。
// - readerOptions：整批共享的实际Read额度。
// 返回：内部读取计划和独立声明切片；所有选择、nil、路径、平台或容量错误均发生在实际Read/Open之前。
func freezeSecretSources(ctx context.Context, root *os.Root, options DecodeOptions, sources []Source, readerOptions ReaderOptions) (*FilePlan, []Source, error) {
	limit, err := inputLimit(options, len(sources))
	if err != nil {
		return nil, nil, err
	}
	if len(sources) == 0 {
		return nil, nil, secretError(options.ID, NoFragments)
	}
	if readerOptions.ReadCalls == 0 {
		readerOptions.ReadCalls = 65536
	}
	if readerOptions.ReadCalls < 1 || readerOptions.ReadCalls > MaxReadCalls {
		return nil, nil, secretError(options.ID, InvalidLimit)
	}
	frozen := make([]Source, len(sources))
	paths := make([]string, 0, len(sources))
	for index, source := range sources {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		if source.Provider != nil {
			if source.Reader != nil || source.File != "" {
				return nil, nil, secretError(options.ID, InvalidReference)
			}
			if nilProvider(source.Provider.provider) || !validProviderKey(source.Provider.key) {
				return nil, nil, secretError(options.ID, InvalidProvider)
			}
			// 复制绑定句柄而不是保留宿主变量地址，后续变量替换不能改变本次已授权的adapter和key。
			bound := *source.Provider
			source.Provider = &bound
		} else if source.File != "" {
			if source.Reader != nil {
				return nil, nil, secretError(options.ID, InvalidReference)
			}
			paths = append(paths, source.File)
		} else if source.Reader == nil || nilSecretReader(source.Reader) {
			return nil, nil, secretError(options.ID, InvalidReader)
		}
		frozen[index] = source
	}
	plan := &FilePlan{
		options: options,
		limit:   limit,
		calls:   readerOptions.ReadCalls,
	}
	if len(paths) > 0 {
		plan, err = NewFilePlan(root, options, paths, readerOptions)
		if err != nil {
			return nil, nil, err
		}
		index := 0
		for position := range frozen {
			if frozen[position].File != "" {
				frozen[position].File = plan.paths[index]
				index++
			}
		}
	}
	return plan, frozen, nil
}

// String 业务作用：避免默认格式化展开文件路径或Reader内部材料。
// 参数说明: 无。
// 返回：固定类型名称，不表明原始来源值。
func (s Source) String() string {
	return "nasecret.Source"
}

// GoString 业务作用：保持详细来源格式化中的定位符与材料保护。
// 参数说明: 无。
// 返回：固定类型名称。
func (s Source) GoString() string {
	return s.String()
}

// LogValue 业务作用：阻止结构化日志遍历来源Reader或路径元数据。
// 参数说明: 无。
// 返回：固定类型名称字符串。
func (s Source) LogValue() slog.Value {
	return slog.StringValue(s.String())
}

// MarshalJSON 业务作用：避免通用JSON序列化意外展开来源路径或读取器的公开字段。
// 参数说明: 无。
// 返回：固定空对象，不执行来源读取或序列化Reader。
func (s Source) MarshalJSON() ([]byte, error) {
	return []byte("{}"), nil
}
