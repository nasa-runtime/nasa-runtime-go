package naobject

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
)

const nfsChunkVolumeMarker = ".nasa-nfs-volume"
const nfsChunkUploadKeyPrefix = "nasa:object:nfs:upload:"

// NFSChunkReceipt 描述已在指定存储卷确认的完整对象。
type NFSChunkReceipt struct {
	Path   string
	Bytes  int64
	SHA256 [32]byte
}

// NFSChunkPublisher 通过固定域的缓存和受限文件根发布及恢复完整对象。
type NFSChunkPublisher struct {
	sessions *NFSChunkSessions
	root     *os.Root
	volumeID string
}

// NewNFSChunkPublisher 业务作用：把发布和恢复权固定到实际共享存储卷。
// 参数说明：
// - sessions：承载该存储卷原上传计划的 Redis 会话入口。
// - root：宿主在可信挂载目录打开的受限文件根。调用期间由宿主持有。
// 返回：已经建立或核对卷标识的发布入口。无法持久确认该卷身份时拒绝。
func NewNFSChunkPublisher(sessions *NFSChunkSessions, root *os.Root) (*NFSChunkPublisher, error) {
	if sessions == nil || sessions.store == nil || root == nil {
		return nil, chunkErr("NFS 会话或发布根无效")
	}
	volume, err := readNFSChunkVolume(root)
	if errors.Is(err, os.ErrNotExist) {
		volume, err = createNFSChunkVolume(root)
	}
	if err != nil {
		return nil, err
	}
	return &NFSChunkPublisher{
		sessions: sessions,
		root:     root,
		volumeID: volume,
	}, nil
}

// Publish 业务作用：从原完整计划在固定卷发布唯一完整对象，重试时查证同一物理目标。
// 参数说明：
// - ctx：本次源片读取、文件发布和回执确认的范围。
// - plan：同一租户和上传标识下已经接收全部分片的原计划。
// 返回：完整文件和持久完成回执均得到核对后交付；失败时可用同一计划核对原目标。
func (p *NFSChunkPublisher) Publish(ctx context.Context, plan NFSChunkPlan) (NFSChunkReceipt, error) {
	if p == nil || ctx == nil || !p.sessions.acceptsPlan(plan) {
		return NFSChunkReceipt{}, chunkErr("NFS 发布计划无效")
	}
	if err := ctx.Err(); err != nil {
		return NFSChunkReceipt{}, err
	}
	// 持有原卷的共享发布权直到文件和回执动作实际退出，退役不能越过正在进行的发布。
	authority, err := p.lockVolume(ctx, false)
	if err != nil {
		return NFSChunkReceipt{}, err
	}
	defer authority.Close()
	name := strings.TrimPrefix(plan.key, nfsChunkUploadKeyPrefix)
	target := path.Join(plan.spec.TargetDir, name)
	dir, err := filepath.Localize(plan.spec.TargetDir)
	if err != nil {
		return NFSChunkReceipt{}, chunkErr("NFS 目标目录无效")
	}
	complete, err := p.prepare(ctx, plan, target)
	if err != nil {
		return NFSChunkReceipt{}, err
	}
	localTarget := filepath.Join(dir, name)
	found, err := verifyNFSChunkObject(ctx, p.root, localTarget, plan)
	if err != nil {
		return NFSChunkReceipt{}, err
	}
	if !found {
		if complete {
			// 已确认的文件被移除时保留完成事实，旧请求不能重新创建该对象。
			return NFSChunkReceipt{}, chunkErr("NFS 已确认对象不可读取")
		}
		if err := p.root.MkdirAll(dir, 0o755); err != nil {
			return NFSChunkReceipt{}, ioErr("准备 NFS 目标目录失败: %v", err)
		}
		destination, err := p.root.OpenRoot(dir)
		if err != nil {
			return NFSChunkReceipt{}, ioErr("无法取得 NFS 目标目录: %v", err)
		}
		defer destination.Close()
		publishErr := p.publishFile(ctx, destination, name, plan)
		// 再从调用方可见的根核对完整对象，避免把移动后的子目录误当为原目标。
		// 另一副本可能已完成并清理源片，当前调用以完整目标作为恢复证据。
		found, err = verifyNFSChunkObject(ctx, p.root, localTarget, plan)
		if err != nil {
			return NFSChunkReceipt{}, err
		}
		if !found {
			if publishErr != nil {
				return NFSChunkReceipt{}, publishErr
			}
			return NFSChunkReceipt{}, chunkErr("NFS 发布目标不可查证")
		}
	}
	// 确认前同步目标目录。回执丢失时，后续请求仍以相同卷和路径核对完整文件。
	if err := syncNFSChunkDirectory(p.root, dir); err != nil {
		return NFSChunkReceipt{}, err
	}
	if err := ctx.Err(); err != nil {
		return NFSChunkReceipt{}, err
	}
	if err := p.confirm(ctx, plan, target); err != nil {
		return NFSChunkReceipt{}, err
	}
	return NFSChunkReceipt{
		Path:   target,
		Bytes:  plan.total,
		SHA256: plan.spec.TotalSHA256,
	}, nil
}

// lockVolume 业务作用：取得与物理卷标识同 inode 的发布或退役权。
// 参数说明：
// - ctx：原状态迁移等待的期限。
// - exclusive：退役须排除在途发布和其他退役时为真。
// 返回：持有原卷权威的描述符；已换卷、原标记被替换或无法协调时拒绝。
func (p *NFSChunkPublisher) lockVolume(ctx context.Context, exclusive bool) (*os.File, error) {
	before, err := p.root.Lstat(nfsChunkVolumeMarker)
	if err != nil || !before.Mode().IsRegular() {
		return nil, chunkErr("NFS 发布卷身份已失效")
	}
	file, err := p.root.OpenFile(nfsChunkVolumeMarker, os.O_RDWR, 0)
	if err != nil {
		return nil, ioErr("无法打开 NFS 发布卷权威: %v", err)
	}
	if err := lockObjectFile(ctx, file, exclusive); err != nil {
		_ = file.Close()
		return nil, err
	}
	actual, statErr := file.Stat()
	current, pathErr := p.root.Lstat(nfsChunkVolumeMarker)
	if statErr != nil || pathErr != nil || !os.SameFile(before, actual) || !os.SameFile(actual, current) {
		_ = file.Close()
		return nil, chunkErr("NFS 发布卷锁身份已改变")
	}
	// 在真实文件锁取得后从同一 inode 复验卷标识，避免旧 owner 借替换路径取得控制权。
	volume, err := readNFSChunkVolumeValue(file)
	if err != nil || volume != p.volumeID {
		_ = file.Close()
		return nil, chunkErr("NFS 发布卷身份已失效")
	}
	return file, nil
}

// publishFile 业务作用：仅在私有目录写入分片，从已同步的文件独占发布完整对象。
// 参数说明：
// - ctx：原发布调用的期限和取消树。
// - destination：已通过根约束取得的物理目标目录。
// - name：由上传身份派生的固定物理文件名。
// - plan：原持续有效的发布责任和分片摘要。
// 返回：完成独占发布或已有目标等待复验时成功；其它失败回收该次暂存。
func (p *NFSChunkPublisher) publishFile(ctx context.Context, destination *os.Root, name string, plan NFSChunkPlan) error {
	token, err := newNFSChunkToken()
	if err != nil {
		return err
	}
	dir := ".nasa-nfs-stage-" + token
	if err := destination.Mkdir(dir, 0o700); err != nil {
		return ioErr("创建 NFS 私有暂存失败: %v", err)
	}
	staged := filepath.Join(dir, "payload")
	defer func() {
		_ = destination.Remove(staged)
		_ = destination.Remove(dir)
	}()
	file, err := destination.OpenFile(staged, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o640)
	if err != nil {
		return ioErr("无法打开 NFS 暂存文件: %v", err)
	}
	if err := p.writeSessionFile(ctx, file, plan); err != nil {
		_ = file.Close()
		return err
	}
	syncErr, closeErr := file.Sync(), file.Close()
	if err := errors.Join(syncErr, closeErr); err != nil {
		return ioErr("无法同步 NFS 完整暂存文件: %v", err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// 采用同目录独占链接，避免竞争副本替换任何已经存在的目标。
	if err := destination.Link(staged, name); err != nil && !errors.Is(err, os.ErrExist) {
		return ioErr("无法发布 NFS 完整对象: %v", err)
	}
	return nil
}

// writeSessionFile 业务作用：按原序拼接源片，并在发布前验证每片与完整对象的摘要。
// 参数说明：
// - ctx：控制逐片读取和写入的期限。
// - file：本次发布的私有暂存连接。
// - plan：所有位置的 SHA-256 与完整对象摘要。
// 返回：暂存正文逐片和整体均符合计划时成功，否则不产生可发布对象。
func (p *NFSChunkPublisher) writeSessionFile(ctx context.Context, file *os.File, plan NFSChunkPlan) error {
	digest := sha256.New()
	for index, expected := range plan.spec.Parts {
		if err := ctx.Err(); err != nil {
			return err
		}
		data, err := p.readPart(ctx, plan, index+1)
		if err != nil {
			return err
		}
		if sha256.Sum256(data) != expected.SHA256 {
			return chunkErr("NFS 持久分片摘要与原计划不符")
		}
		if _, err := file.Write(data); err != nil {
			return ioErr("无法写入 NFS 暂存文件: %v", err)
		}
		_, _ = digest.Write(data)
	}
	if !bytes.Equal(digest.Sum(nil), plan.spec.TotalSHA256[:]) {
		return chunkErr("NFS 完整对象摘要与原计划不符")
	}
	return nil
}

// verifyNFSChunkObject 业务作用：根据固定路径的实际文件身份、类型和有限正文证明是否可采用原对象。
// 参数说明：
// - ctx：对象复验的取消范围。
// - root：持有原卷权限的文件根。
// - target：原固定对象的相对物理位置。
// - plan：用于比对长度和摘要的原业务计划。
// 返回：完整匹配时为真，确实缺席时为空，损坏或路径异常时禁止采用。
func verifyNFSChunkObject(ctx context.Context, root *os.Root, target string, plan NFSChunkPlan) (bool, error) {
	file, err := openVerifiedNFSFile(ctx, root, target, plan.total, plan.spec.TotalSHA256)
	if err != nil || file == nil {
		return false, err
	}
	_ = file.Close()
	return true, nil
}

// openVerifiedNFSFile 业务作用：持有并复验该文件的原 inode 和完整正文，派生可继续读取同一个描述符。
// 参数说明：
// - ctx：读取和完整性验证的期限。
// - root：持有原卷的受限根。
// - target：原计划固定的相对路径。
// - size：已确认的原正文长度。
// - expected：原正文的 SHA-256。
// 返回：已完整验证的原文件或确切缺席。证据冲突时拒绝；调用方负责关闭取得的描述符。
func openVerifiedNFSFile(ctx context.Context, root *os.Root, target string, size int64, expected [32]byte) (*os.File, error) {
	before, err := root.Lstat(target)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil || !before.Mode().IsRegular() || before.Size() != size {
		return nil, chunkErr("NFS 目标文件类型或长度无法证明")
	}
	f, err := root.Open(target)
	if err != nil {
		return nil, ioErr("无法读取 NFS 固定目标: %v", err)
	}
	verified := false
	defer func() {
		if !verified {
			_ = f.Close()
		}
	}()
	actual, err := f.Stat()
	if err != nil || !os.SameFile(before, actual) || actual.Size() != size {
		return nil, chunkErr("NFS 固定目标的实际身份发生变化")
	}
	digest := sha256.New()
	reader := nfsChunkContextReader{
		ctx:    ctx,
		reader: f,
	}
	if _, err := io.CopyN(digest, reader, size); err != nil {
		return nil, ioErr("无法完整复验 NFS 对象: %v", err)
	}
	var trailing [1]byte
	if read, err := reader.Read(trailing[:]); read != 0 || !errors.Is(err, io.EOF) {
		return nil, chunkErr("NFS 对象长度发生变化")
	}
	if !bytes.Equal(digest.Sum(nil), expected[:]) {
		return nil, chunkErr("NFS 固定对象摘要与原计划不符")
	}
	verified = true
	return f, nil
}

type nfsChunkContextReader struct {
	ctx    context.Context
	reader io.Reader
}

// Read 业务作用：在实际文件读取之间复验原请求期限。
// 参数说明：
// - dest：此次读取的有限缓冲区。
// 返回：实际读取的字节数，取消时保留其原错误。
func (r nfsChunkContextReader) Read(dest []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.Read(dest)
}

// newNFSChunkToken 业务作用：为本地物理准备动作生成独立临时身份。
// 参数说明: 无。
// 返回：无法从并发调用推导的固定长度标记，随机源失败时拒绝创建临时路径。
func newNFSChunkToken() (string, error) {
	var entropy [32]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		return "", ioErr("无法生成 NFS 暂存身份: %v", err)
	}
	return hex.EncodeToString(entropy[:]), nil
}

// readNFSChunkVolume 业务作用：从实际原文件根复验卷标识，而非从配置名称推断卷身份。
// 参数说明：
// - root：宿主已打开的受限文件根。
// 返回：完整卷标识。确切缺席时保留文件错误以允许首次初始化。
func readNFSChunkVolume(root *os.Root) (string, error) {
	info, err := root.Lstat(nfsChunkVolumeMarker)
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() || info.Size() != 64 {
		return "", chunkErr("NFS 卷标识文件无效")
	}
	f, err := root.Open(nfsChunkVolumeMarker)
	if err != nil {
		return "", err
	}
	defer f.Close()
	actual, err := f.Stat()
	if err != nil || !os.SameFile(info, actual) {
		return "", chunkErr("NFS 卷标识实际身份发生变化")
	}
	return readNFSChunkVolumeValue(f)
}

// readNFSChunkVolumeValue 业务作用：只从已复验的物理标记读取规范卷号。
// 参数说明：
// - file：从起始位置读取的原卷标记描述符。
// 返回：受限读取后的规范标识；内容损坏时不能取得卷身份。
func readNFSChunkVolumeValue(file *os.File) (string, error) {
	value, err := io.ReadAll(io.LimitReader(file, 65))
	if err != nil {
		return "", err
	}
	text := string(value)
	if _, err := hex.DecodeString(text); err != nil || len(value) != 64 || text != strings.ToLower(text) {
		return "", chunkErr("NFS 卷标识内容无效")
	}
	return text, nil
}

// createNFSChunkVolume 业务作用：让同一物理卷的多个副本采用首次持久化的唯一标识。
// 参数说明：
// - root：待确认的原实际文件根。
// 返回：持久确认的卷标识。竞争时采用已存在的完整标识，失败时不取得发布权。
func createNFSChunkVolume(root *os.Root) (string, error) {
	token, err := newNFSChunkToken()
	if err != nil {
		return "", err
	}
	temporary := ".nasa-nfs-volume-" + token
	f, err := root.OpenFile(temporary, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return "", err
	}
	defer root.Remove(temporary)
	_, writeErr := f.WriteString(token)
	syncErr, closeErr := f.Sync(), f.Close()
	if err := errors.Join(writeErr, syncErr, closeErr); err != nil {
		return "", err
	}
	// 独占链接使另一副本只能读取已经同步的卷标识，不会读到半写标记。
	if err := root.Link(temporary, nfsChunkVolumeMarker); err != nil && !errors.Is(err, os.ErrExist) {
		return "", err
	}
	if err := syncNFSChunkDirectory(root, "."); err != nil {
		return "", err
	}
	return readNFSChunkVolume(root)
}

// syncNFSChunkDirectory 业务作用：确认目标目录至原文件根的路径均已持久化，再允许记录完成。
// 参数说明：
// - root：当前实际卷的文件根。
// - dir：从此处开始同步的相对目标目录。
// 返回：目录同步和关闭成功时返回 nil；失败保留原对象供查证。
func syncNFSChunkDirectory(root *os.Root, dir string) error {
	for current := dir; ; current = filepath.Dir(current) {
		f, err := root.Open(current)
		if err != nil {
			return ioErr("无法打开 NFS 发布目录: %v", err)
		}
		syncErr, closeErr := f.Sync(), f.Close()
		if err := errors.Join(syncErr, closeErr); err != nil {
			return ioErr("无法同步 NFS 发布目录: %v", err)
		}
		if current == "." {
			return nil
		}
	}
}
