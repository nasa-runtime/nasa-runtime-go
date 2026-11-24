package nagrpc_build

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

var (
	ErrInput     = errors.New("nagrpc-build: invalid compiler inputs")
	ErrToolchain = errors.New("nagrpc-build: protoc identity unavailable or mismatched")
	ErrCompiler  = errors.New("nagrpc-build: protoc compilation failed")
)

// CompileOptions 声明一个真实 HOST protoc、明确输入根及同一次构建的期限。
type CompileOptions struct {
	Protoc      string // 显式 HOST protoc 绝对路径。
	Version     string // 精确匹配 libprotoc 输出的版本部分。
	Protos      []string
	IncludeDirs []string
	Timeout     time.Duration // 零值一分钟。
	Baseline    []byte        // 空指针表示首次建立，已提供的基准必须有效。
}

type descriptorBuild struct {
	executable string
	version    string
	protos     []string
	includes   []string
	timeout    time.Duration
}

// CompileDescriptor 业务作用：使用宿主已固定的 protoc 生成与审核同一次完整协议描述。
// 参数说明：
// - ctx：版本复验、生成和审核共享的原期限。
// - options：已经确定的工具与输入集合，调用期间不得并发修改。
// 返回：包含全部依赖和真实摘要的 descriptor。任一环节失败都不会交付部分构建结果。
func CompileDescriptor(ctx context.Context, options CompileOptions) (*Descriptor, error) {
	build, err := runBuild(ctx, options, nil)
	if err != nil {
		return nil, err
	}
	return build.descriptor, nil
}

// runBuild 业务作用：让 descriptor 和可选 Go 源共享实际工具、输入、期限和基准审核。
// 参数说明：
// - ctx：原构建的父期限。
// - options：工具与编译输入。
// - generator：可选的固定 Go 插件组。
// 返回：同一次编译的完整产品。任一失败时回收私有工作目录，不交付部分输出。
func runBuild(ctx context.Context, options CompileOptions, generator *goToolchain) (*GoArtifact, error) {
	if ctx == nil {
		return nil, ErrInput
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	build, err := freezeBuild(options)
	if err != nil {
		return nil, err
	}
	budget, cancel := context.WithTimeout(ctx, build.timeout)
	defer cancel()
	var baseline *Descriptor
	if options.Baseline != nil {
		baseline, err = ParseDescriptor(options.Baseline)
		if err != nil {
			return nil, err
		}
	}
	if err := verifyTool(budget, build.executable, "libprotoc "+build.version); err != nil {
		return nil, err
	}
	if generator != nil {
		if err := generator.verify(budget); err != nil {
			return nil, err
		}
	}
	scratch, err := os.MkdirTemp("", "nagrpc-descriptor-")
	if err != nil {
		return nil, ErrCompiler
	}
	defer os.RemoveAll(scratch)
	target := filepath.Join(scratch, "protocol.pb")
	args := []string{
		"--include_imports",
		"--descriptor_set_out=" + target,
	}
	output := filepath.Join(scratch, "go")
	if generator != nil {
		if err := os.Mkdir(output, 0o700); err != nil {
			return nil, ErrGeneratedOutput
		}
		args = append(args, generator.arguments(output)...)
	}
	for _, include := range build.includes {
		args = append(args, "--proto_path="+include)
	}
	args = append(args, build.protos...)
	command := exec.CommandContext(budget, build.executable, args...)
	command.Dir = scratch
	command.WaitDelay = 300 * time.Millisecond
	// 先在独占工作目录完成编译和检查，失败时外部产物位置不会出现未验收数据。
	if command.Run() != nil {
		return nil, errors.Join(ErrCompiler, budget.Err())
	}
	data, err := readBuildArtifact(target)
	if err != nil {
		return nil, err
	}
	descriptor, err := ParseDescriptor(data)
	if err != nil {
		return nil, err
	}
	if baseline != nil {
		// 已批准的旧协议仍拥有兼容约束，只有兼容的候选才会交付给生成或目录发布。
		if err := compareDescriptors(baseline, descriptor); err != nil {
			return nil, err
		}
	}
	var sources []GoSource
	if generator != nil {
		sources, err = collectGoSources(budget, output)
		if err != nil {
			return nil, err
		}
	}
	if err := budget.Err(); err != nil {
		return nil, err
	}
	return &GoArtifact{
		descriptor: descriptor,
		sources:    sources,
	}, nil
}

// freezeBuild 业务作用：确定物理工具、允许的导入根及原输入的稳定顺序。
// 参数说明：
// - options：宿主选择的工具、输入与构建期限。
// 返回：无网络和无子进程的冻结计划；路径、数量、重复或越界时拒绝。
func freezeBuild(options CompileOptions) (descriptorBuild, error) {
	var result descriptorBuild
	if !filepath.IsAbs(options.Protoc) || options.Version == "" || len(options.Version) > 64 ||
		strings.ContainsAny(options.Version, "\x00\r\n\t ") ||
		len(options.Protos) == 0 || len(options.Protos) > MaxProtoFiles ||
		len(options.IncludeDirs) == 0 || len(options.IncludeDirs) > MaxProtoFiles {
		return result, ErrInput
	}
	executable, err := canonicalBuildPath(options.Protoc, false)
	if err != nil {
		return result, ErrToolchain
	}
	timeout := options.Timeout
	if timeout == 0 {
		timeout = time.Minute
	}
	if timeout <= 0 || timeout > time.Hour {
		return result, ErrInput
	}
	includes := make([]string, 0, len(options.IncludeDirs))
	defined := make(map[string]struct{}, len(options.IncludeDirs))
	for _, path := range options.IncludeDirs {
		path, err := canonicalBuildPath(path, true)
		if err != nil || strings.Contains(path, "=") {
			return result, ErrInput
		}
		if _, exists := defined[path]; exists {
			return result, ErrInput
		}
		defined[path] = struct{}{}
		includes = append(includes, path)
	}
	declared := make(map[string]struct{}, len(options.Protos))
	protos := make([]string, 0, len(options.Protos))
	for _, source := range options.Protos {
		path, err := canonicalBuildPath(source, false)
		if err != nil || !inInclude(path, includes) {
			// 输入在显式导入树内才允许成为发布制品的一部分，避免符号链接转向外部源。
			return result, ErrInput
		}
		if _, exists := declared[path]; exists {
			return result, ErrInput
		}
		declared[path] = struct{}{}
		protos = append(protos, path)
	}
	slices.Sort(protos)
	return descriptorBuild{
		executable: executable,
		version:    options.Version,
		protos:     protos,
		includes:   includes,
		timeout:    timeout,
	}, nil
}

// canonicalBuildPath 业务作用：冻结真实物理输入路径，避免设备或别名改变已验证的构建边界。
// 参数说明：
// - path：宿主明确指定的协议、工具或导入根。
// - directory：该路径是否应该指向目录。
// 返回：真实目录或普通文件的绝对路径。无法规范化或对象类型错误时拒绝。
func canonicalBuildPath(path string, directory bool) (string, error) {
	if path == "" || len(path) > 4096 || strings.ContainsAny(path, "\x00\n\r") {
		return "", ErrInput
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return "", ErrInput
	}
	physical, err := filepath.EvalSymlinks(absolute)
	if err != nil {
		return "", ErrInput
	}
	info, err := os.Stat(physical)
	if err != nil || directory && !info.IsDir() || !directory && !info.Mode().IsRegular() {
		return "", ErrInput
	}
	return physical, nil
}

// inInclude 业务作用：确认实际协议源处于允许导入根中，并且存在稳定相对描述符身份。
// 参数说明：
// - path：已经解析真实路径的协议文件。
// - includes：按宿主声明顺序保留的物理导入根。
// 返回：至少一个合法相对路径可以表达该协议源时为 true。
func inInclude(path string, includes []string) bool {
	for _, include := range includes {
		relative, err := filepath.Rel(include, path)
		if err == nil && descriptorPath(filepath.ToSlash(relative)) {
			return true
		}
	}
	return false
}

// verifyTool 业务作用：在任何生成开始前确认固定宿主工具报告的完整版本。
// 参数说明：
// - ctx：同一构建的剩余期限。
// - path：宿主明确固定的实际可执行文件。
// - expected：允许的完整版本输出。
// 返回：精确身份匹配时成功，无法执行、超限或版本变化时拒绝编译。
func verifyTool(ctx context.Context, path, expected string) error {
	var version toolVersion
	command := exec.CommandContext(ctx, path, "--version")
	command.Stdout = &version
	command.WaitDelay = 300 * time.Millisecond
	if command.Run() != nil || version.overflow || strings.TrimSpace(version.data.String()) != expected {
		return errors.Join(ErrToolchain, ctx.Err())
	}
	return nil
}

type toolVersion struct {
	data     bytes.Buffer
	overflow bool
}

// Write 业务作用：只保留有限版本信息，同时让已启动工具正常退出。
// 参数说明：
// - data：外部命令输出的下一批字节。
// 返回：消费原输出。超限记录由实际版本检查拒绝，不保留超限正文。
func (v *toolVersion) Write(data []byte) (int, error) {
	n := min(len(data), 256-v.data.Len())
	_, _ = v.data.Write(data[:n])
	v.overflow = v.overflow || n < len(data)
	return len(data), nil
}

// readBuildArtifact 业务作用：从本次隔离目录加载编译器输出的有限完整描述符。
// 参数说明：
// - path：该次构建唯一的私有输出路径。
// 返回：至多 MaxDescriptorBytes 的普通文件内容。失败无部分数据。
func readBuildArtifact(path string) ([]byte, error) {
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() == 0 || info.Size() > MaxDescriptorBytes {
		return nil, ErrDescriptor
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, ErrDescriptor
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, MaxDescriptorBytes+1))
	if err != nil || len(raw) == 0 || len(raw) > MaxDescriptorBytes {
		return nil, ErrDescriptor
	}
	return raw, nil
}
