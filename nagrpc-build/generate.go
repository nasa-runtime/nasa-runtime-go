package nagrpc_build

import (
	"context"
	"errors"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"unicode"
)

var ErrGeneratedOutput = errors.New("nagrpc-build: invalid or oversized generated Go output")

const (
	maxGoSourceBytes = 16 << 20
	maxGoBundleBytes = 32 << 20
)

// Plugin 固定宿主构建机中明确指定的官方 Go 插件及完整版本输出。
type Plugin struct {
	Path    string
	Version string
}

// GoOptions 固定一次生成所需的原协议、Go module 与标准插件。
type GoOptions struct {
	Compile  CompileOptions
	Module   string
	Protobuf Plugin
	GRPC     Plugin
}

// GoSource 是待写入指定模块的生成 Go 文件。
type GoSource struct {
	Path string
	Data []byte
}

// GoArtifact 保留一套已完成 protobuf 与 gRPC 生成的源和同次描述符。
type GoArtifact struct {
	descriptor *Descriptor
	sources    []GoSource
}

type goToolchain struct {
	module   string
	protobuf Plugin
	grpc     Plugin
}

// GenerateGo 业务作用：用显式 Go 插件在一次 protoc 调用中生成标准消息、客户端、服务端及完整描述符。
// 参数说明：
// - ctx：版本、实际生成、依赖检查及兼容审核的整个构建期限。
// - options：声明真实编译输入、目标 Go module 与工具，调用期间不得并发修改。
// 返回：可交付给 Go 构建的独立源和同次 descriptor。任一阶段失败不交付部分文件。
func GenerateGo(ctx context.Context, options GoOptions) (*GoArtifact, error) {
	if ctx == nil {
		return nil, ErrInput
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	tools, err := prepareGo(options)
	if err != nil {
		return nil, err
	}
	return runBuild(ctx, options.Compile, &tools)
}

// Descriptor 业务作用：交付与当前生成源同一 protoc 调用的完整协议证据。
// 参数说明: 无。
// 返回：不可变的审核描述符，空句柄返回 nil。
func (a *GoArtifact) Descriptor() *Descriptor {
	if a == nil {
		return nil
	}
	return a.descriptor
}

// Sources 业务作用：交付使用当前 Go module 路径的全部生成源。
// 参数说明: 无。
// 返回：按文件路径排序的独立列表及字节副本，修改不影响生成凭据。
func (a *GoArtifact) Sources() []GoSource {
	if a == nil {
		return nil
	}
	result := slices.Clone(a.sources)
	for i := range result {
		result[i].Data = slices.Clone(result[i].Data)
	}
	return result
}

// prepareGo 业务作用：约束输出按明确 Go module 布局，并把两个插件绑定到独立的真实可执行文件。
// 参数说明：
// - options：宿主声明的目标 module、插件和完整版本输出。
// 返回：通过输入校验的本地工具组。非法 module、工具路径或身份拒绝。
func prepareGo(options GoOptions) (goToolchain, error) {
	if len(options.Module) > 512 || options.Module == "." || !fs.ValidPath(options.Module) ||
		strings.ContainsFunc(options.Module, func(ch rune) bool {
			return ch > unicode.MaxASCII || !unicode.IsLetter(ch) && !unicode.IsDigit(ch) && !strings.ContainsRune("/._-", ch)
		}) {
		return goToolchain{}, ErrInput
	}
	protobuf, err := preparePlugin(options.Protobuf, "protoc-gen-go ")
	if err != nil {
		return goToolchain{}, err
	}
	grpc, err := preparePlugin(options.GRPC, "protoc-gen-go-grpc ")
	if err != nil {
		return goToolchain{}, err
	}
	if protobuf.Path == grpc.Path {
		return goToolchain{}, ErrInput
	}
	return goToolchain{
		module:   options.Module,
		protobuf: protobuf,
		grpc:     grpc,
	}, nil
}

// preparePlugin 业务作用：固定匹配官方插件类型的明确工具身份，防止从 PATH 或其它目录回退查找。
// 参数说明：
// - plugin：绝对路径和完整预期版本。
// - prefix：该插件身份的固定版本前缀。
// 返回：规范化的可执行文件和期望版本；路径错误或版本归属不明确时拒绝。
func preparePlugin(plugin Plugin, prefix string) (Plugin, error) {
	if !filepath.IsAbs(plugin.Path) || len(plugin.Version) <= len(prefix) || len(plugin.Version) > 128 ||
		!strings.HasPrefix(plugin.Version, prefix) || strings.TrimSpace(plugin.Version) != plugin.Version ||
		strings.ContainsAny(plugin.Version, "\x00\r\n\t") {
		return Plugin{}, ErrInput
	}
	path, err := canonicalBuildPath(plugin.Path, false)
	if err != nil {
		return Plugin{}, ErrToolchain
	}
	plugin.Path = path
	return plugin, nil
}

// verify 业务作用：启动正式生成前确认两个原插件都符合声明的 Go 生成 ABI。
// 参数说明：
// - ctx：原构建截止点。
// 返回：两种真实工具版本匹配时成功，任何不符停止生成。
func (tool goToolchain) verify(ctx context.Context) error {
	if err := verifyTool(ctx, tool.protobuf.Path, tool.protobuf.Version); err != nil {
		return err
	}
	return verifyTool(ctx, tool.grpc.Path, tool.grpc.Version)
}

// arguments 业务作用：使官方插件生成可跨包引用的同 module 布局，并把产物保存在本次独立目录。
// 参数说明：
// - output：本次已准备的私有输出根。
// 返回：可直接传给 protoc 的固定参数，不依赖 shell 或进程 PATH。
func (tool goToolchain) arguments(output string) []string {
	return []string{
		"--plugin=protoc-gen-go=" + tool.protobuf.Path,
		"--plugin=protoc-gen-go-grpc=" + tool.grpc.Path,
		"--go_out=" + output,
		"--go_opt=module=" + tool.module,
		"--go-grpc_out=" + output,
		"--go-grpc_opt=module=" + tool.module,
	}
}

// collectGoSources 业务作用：在交付前完整读取并校验本次插件输出，防止部分文件或路径逃逸进入构建。
// 参数说明：
// - ctx：与编译共享的最终验收期限。
// - output：本次 protoc 独有的生成根。
// 返回：有界且语法有效的全部 Go 文件；空输出、异常路径或总字节超限时拒绝。
func collectGoSources(ctx context.Context, output string) ([]GoSource, error) {
	var sources []GoSource
	remaining := maxGoBundleBytes
	err := filepath.WalkDir(output, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return ErrGeneratedOutput
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		relative, err := filepath.Rel(output, path)
		relative = filepath.ToSlash(relative)
		if err != nil || !entry.Type().IsRegular() || !fs.ValidPath(relative) || !strings.HasSuffix(relative, ".pb.go") ||
			len(relative) > 1024 || len(sources) >= 2*MaxProtoFiles {
			return ErrGeneratedOutput
		}
		raw, err := readGoSource(path, min(remaining, maxGoSourceBytes))
		if err != nil {
			return err
		}
		if _, err := parser.ParseFile(token.NewFileSet(), relative, raw, parser.SkipObjectResolution); err != nil {
			return ErrGeneratedOutput
		}
		remaining -= len(raw)
		sources = append(sources, GoSource{
			Path: relative,
			Data: raw,
		})
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(sources) == 0 {
		return nil, ErrGeneratedOutput
	}
	return sources, nil
}

// readGoSource 业务作用：在本次剩余制品额度内读完一个插件文件，拒绝读到不稳定或超限内容。
// 参数说明：
// - path：已确认为本次输出树中的普通文件。
// - remaining：该文件可消费的最大字节数。
// 返回：完整的生成 Go 字节，不交付空文件或越界结果。
func readGoSource(path string, remaining int) ([]byte, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, ErrGeneratedOutput
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > int64(remaining) {
		return nil, ErrGeneratedOutput
	}
	raw, err := io.ReadAll(io.LimitReader(file, int64(remaining)+1))
	if err != nil || len(raw) == 0 || len(raw) > remaining {
		return nil, ErrGeneratedOutput
	}
	return raw, nil
}
