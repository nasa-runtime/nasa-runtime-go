package nagrpc_build

import (
	"archive/zip"
	"context"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"time"
)

const (
	DescriptorEntry = "nagrpc.descriptor.bin"
	DigestEntry     = "nagrpc.descriptor.sha256"
)

var ErrOutputExists = errors.New("nagrpc-build: archive destination already exists")

// WriteArchive 业务作用：将同次生成的 Go 源、完整描述符和摘要一次发布到新的可复现 ZIP。
// 参数说明：
// - ctx：生成 ZIP 和提交目录项的原调用期限。
// - destination：父目录已存在的目标文件路径，要求该文件名尚未被占用。
// 返回：完整归档原子可见时成功。失败或并发占用时不修改已存在的目标。
func (a *GoArtifact) WriteArchive(ctx context.Context, destination string) error {
	if a == nil || a.descriptor == nil || len(a.sources) == 0 || ctx == nil || destination == "" {
		return ErrInput
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	path, err := filepath.Abs(destination)
	if err != nil {
		return ErrInput
	}
	if _, err := os.Lstat(path); err == nil {
		return ErrOutputExists
	} else if !errors.Is(err, os.ErrNotExist) {
		return ErrGeneratedOutput
	}
	stage, err := os.CreateTemp(filepath.Dir(path), ".nagrpc-artifact-*.tmp")
	if err != nil {
		return ErrGeneratedOutput
	}
	defer os.Remove(stage.Name())
	defer stage.Close()
	if err := a.encodeArchive(ctx, stage); err != nil {
		return err
	}
	if stage.Sync() != nil || stage.Close() != nil {
		return ErrGeneratedOutput
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// 只在已验收且写完的同目录文件创建完整链接，避免竞争写入覆盖先行发布的制品。
	if err := os.Link(stage.Name(), path); errors.Is(err, os.ErrExist) {
		return ErrOutputExists
	} else if err != nil {
		return ErrGeneratedOutput
	}
	return nil
}

// encodeArchive 业务作用：以固定顺序和元数据写入 Go 源、同次描述符与原内容身份。
// 参数说明：
// - ctx：归档的剩余期限。
// - writer：调用方独占的同次归档目标。
// 返回：ZIP 所有条目和中央目录写完时成功，未完成的私有输出由原调用回收。
func (a *GoArtifact) encodeArchive(ctx context.Context, writer io.Writer) error {
	output := zip.NewWriter(writer)
	for _, source := range a.sources {
		if err := writeZipEntry(ctx, output, source.Path, source.Data); err != nil {
			return err
		}
	}
	if err := writeZipEntry(ctx, output, DescriptorEntry, a.descriptor.data); err != nil {
		return err
	}
	sum := a.descriptor.digest
	if err := writeZipEntry(ctx, output, DigestEntry, []byte(hex.EncodeToString(sum[:])+"\n")); err != nil {
		return err
	}
	if output.Close() != nil {
		return ErrGeneratedOutput
	}
	return nil
}

// writeZipEntry 业务作用：交付与宿主时钟和权限无关的可复现制品条目。
// 参数说明：
// - ctx：原归档限制。
// - output：本次独占 ZIP 编码器。
// - name：已核验的模块相对文件名或固定协议产物名。
// - content：同一生成物中已冻结的完整字节。
// 返回：完整条目写入成功或稳定的输出错误。
func writeZipEntry(ctx context.Context, output *zip.Writer, name string, content []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	header := &zip.FileHeader{
		Name:     name,
		Method:   zip.Deflate,
		Modified: time.Date(1980, time.January, 1, 0, 0, 0, 0, time.UTC),
	}
	header.SetMode(0o644)
	writer, err := output.CreateHeader(header)
	if err != nil {
		return ErrGeneratedOutput
	}
	n, err := writer.Write(content)
	if err != nil || n != len(content) {
		return ErrGeneratedOutput
	}
	return nil
}
