package nasecret

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	// MaxFilePathBytes 限制单份冻结相对路径的UTF-8字节数。
	MaxFilePathBytes = 4096
	// MaxFilePlanBytes 限制全部路径文本的累计字节数，不计算材料正文。
	MaxFilePlanBytes = 64 << 10
)

// FilePlan 冻结同一材料的根能力、路径顺序、编码与读取预算，可并发加载，结果各自独立。
// Root仍由宿主拥有；每次Load负责自己打开的文件，不持有长期文件句柄或发布权。
type FilePlan struct {
	root    *os.Root
	options DecodeOptions
	paths   []string
	limit   int
	calls   int
}

// NewFilePlan 业务作用：固定文件分片的来源权限与顺序，使候选正文不能改变读取计划。
// 参数说明：
// - root：宿主通过os.OpenRoot取得的已初始化根，所有使用者结束之后才由宿主关闭。
// - options：材料ID、编码和最终字节上限，构造后不可变。
// - paths：1至32份规范相对路径，每项最多4096字节、累计64KiB；保留重复项和声明顺序。
// - readerOptions：所有文件共用的实际Read次数额度，零值采用65536。
// 返回：完整校验及复制后的计划；非法规格或不支持平台拒绝，不打开来源、枚举目录或启动后台任务。
func NewFilePlan(root *os.Root, options DecodeOptions, paths []string, readerOptions ReaderOptions) (result *FilePlan, err error) {
	normal := false
	defer func() {
		observeSecretFile(0, err, normal, len(paths), 0)
	}()
	if !secretFileSupported {
		normal = true
		return nil, secretError(options.ID, Unsupported)
	}
	if root == nil {
		normal = true
		return nil, secretError(options.ID, InvalidReference)
	}
	limit, err := inputLimit(options, len(paths))
	if err != nil {
		normal = true
		return nil, err
	}
	if len(paths) == 0 {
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
	total := 0
	for _, path := range paths {
		if len(path) > MaxFilePathBytes || len(path) > MaxFilePlanBytes-total {
			normal = true
			return nil, secretError(options.ID, ReferenceLimit)
		}
		if !utf8.ValidString(path) || !filepath.IsLocal(path) || path == "." || filepath.Clean(path) != path || strings.ContainsFunc(path, unicode.IsControl) {
			normal = true
			return nil, secretError(options.ID, InvalidReference)
		}
		total += len(path)
	}
	frozen := make([]string, len(paths))
	for index, path := range paths {
		frozen[index] = strings.Clone(path)
	}
	options.ID = strings.Clone(options.ID)
	result = &FilePlan{
		root:    root,
		options: options,
		paths:   frozen,
		limit:   limit,
		calls:   readerOptions.ReadCalls,
	}
	normal = true
	return result, nil
}

// Load 业务作用：在固定根内依序读取并关闭全部普通文件，再交付一次完整解码后的独立材料。
// 参数说明：
// - ctx：打开、元数据、读取和解码边界的取消与期限，不抢占已经进入的内核I/O或日志。
// 返回：全部来源及关闭成功才交付材料；失败或异常清除私有缓冲，不关闭借入Root，不修改先前结果。
func (p *FilePlan) Load(ctx context.Context) (result *SecretBytes, err error) {
	var body, scratch []byte
	calls, files := 0, 0
	normal, delivered := false, false
	defer func() {
		erase(scratch)
		erase(body)
		defer func() {
			if !delivered && result != nil {
				result.destroyMaterial()
			}
		}()
		observeSecretFile(1, err, normal, files, calls)
		delivered = normal && err == nil && result != nil
	}()
	if p == nil || p.root == nil || len(p.paths) == 0 || p.limit <= 0 || p.calls <= 0 {
		normal = true
		return nil, secretError("", InvalidReference)
	}
	if ctx == nil {
		normal = true
		return nil, secretError(p.options.ID, InvalidContext)
	}
	scratch = make([]byte, min(32<<10, p.limit+1))
	for _, path := range p.paths {
		if err := ctx.Err(); err != nil {
			normal = true
			return nil, err
		}
		// 剩余Read额度不足时连下一份文件都不打开，不能扩大一次已被预算拒绝的外部操作。
		if calls >= p.calls {
			normal = true
			return nil, secretError(p.options.ID, ReadLimit)
		}
		if err := p.readFile(ctx, path, scratch, &body, &calls); err != nil {
			normal = true
			return nil, err
		}
		files++
	}
	// 所有真实Close已经完成；即使后续解码拒绝，也不存在借由返回值遗漏的文件关闭责任。
	result, err = DecodeFragments(ctx, p.options, [][]byte{body})
	normal = true
	return result, err
}

// readFile 业务作用：用同一实际句柄读取普通文件，在交还责任前复核来源观察并真实关闭。
// 参数说明：
// - ctx：实际文件操作前后复核的取消与期限。
// - path：计划中的固定相对路径，只交给借入Root访问。
// - scratch：本次Load独占的有限读取缓冲。
// - body：本次Load已拼接的私有前缀，失败后由Load清除。
// - calls：整批共用的实际Read次数计数。
// 返回：EOF、句柄和路径元数据一致且关闭成功才完成；Close失败保留首要脱敏错误，任何退出路径都承担关闭责任。
func (p *FilePlan) readFile(ctx context.Context, path string, scratch []byte, body *[]byte, calls *int) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	file, openErr := openSecretFile(p.root, path)
	if openErr != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
		return secretError(p.options.ID, FileReadFailed)
	}
	defer func() {
		// 取消和异常不撤销已取得的句柄责任；关闭发生在材料解码与任何结果交付之前。
		closeErr := file.Close()
		if closeErr != nil {
			err = errors.Join(err, secretError(p.options.ID, CloseFailed))
		}
		observeSecretFileClose(closeErr != nil)
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	before, statErr := file.Stat()
	if statErr != nil {
		return secretError(p.options.ID, FileReadFailed)
	}
	// 只接受实际打开的普通文件；路径先前存在不能证明本句柄可作为有限材料。
	if !before.Mode().IsRegular() {
		return secretError(p.options.ID, FileType)
	}
	if before.Size() < 0 || before.Size() > int64(p.limit-len(*body)) {
		return secretError(p.options.ID, InputTooLarge)
	}
	start := len(*body)
	if err := readSecretFragment(ctx, file, p.options.ID, p.limit, p.calls, scratch, body, calls); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	after, statErr := file.Stat()
	if statErr != nil {
		return secretError(p.options.ID, FileReadFailed)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	current, statErr := p.root.Stat(path)
	// 路径已撤走或换到另一文件时拒绝旧句柄结果，避免把已知过期材料交给使用者。
	if statErr != nil || !sameSecretFile(before, after) || !sameSecretFile(before, current) || int64(len(*body)-start) != before.Size() {
		return secretError(p.options.ID, SourceChanged)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return nil
}

// sameSecretFile 业务作用：核对读取前后普通文件的身份、模式、长度与修改时刻，不把路径字符串当作内容证明。
// 参数说明：
// - before：实际打开句柄在读取前取得的元数据。
// - after：读取后的句柄或根内路径元数据。
// 返回：已观察字段一致；不能排除恢复元数据的并发写入，也不保证之后内容不变。
func sameSecretFile(before, after os.FileInfo) bool {
	return before != nil && after != nil && after.Mode().IsRegular() && os.SameFile(before, after) && before.Size() == after.Size() && before.Mode() == after.Mode() && before.ModTime().Equal(after.ModTime())
}

// String 业务作用：让文件计划的默认格式化不展开Root、路径或材料身份。
// 参数说明: 无。
// 返回：固定类型及有限分片数量，不展示定位符或正文。
func (p FilePlan) String() string {
	return fmt.Sprintf("nasecret.FilePlan{fragments:%d}", len(p.paths))
}

// GoString 业务作用：保持详细格式化中的来源权限信息保护。
// 参数说明: 无。
// 返回：与String相同的非敏感状态。
func (p FilePlan) GoString() string {
	return p.String()
}

// LogValue 业务作用：阻止结构化日志递归展开文件根和路径列表。
// 参数说明: 无。
// 返回：固定类型及分片数量文本。
func (p FilePlan) LogValue() slog.Value {
	return slog.StringValue(p.String())
}
