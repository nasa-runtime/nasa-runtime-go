// Package main 为 gRPC 构建提供本地生成归档及基准兼容校验入口。
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"time"

	grpcbuild "nasa/nagrpc-build"
)

const usage = "nagrpc-build generate [options] | nagrpc-build check -baseline FILE -candidate FILE"

// main 业务作用：执行一次本地协议生成或兼容校验，确保构建失败通过进程状态传播。
// 参数说明: 无。
// 返回：成功退出为零，输入或构建失败退出为一。
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	err := run(ctx, os.Args[1:])
	stop()
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// run 业务作用：根据明确子命令选择独立兼容检查或整套业务代码发布。
// 参数说明：
// - ctx：本次命令的实际期限及取消来源。
// - args：标准命令行参数，不包含可执行文件名。
// 返回：完整执行后成功，未知命令及无效输入使用稳定错误。
func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("%w: %s", grpcbuild.ErrInput, usage)
	}
	switch args[0] {
	case "generate":
		return generate(ctx, args[1:])
	case "check":
		return check(args[1:])
	case "-h", "--help", "help":
		_, err := fmt.Fprintln(os.Stdout, usage)
		return err
	default:
		return fmt.Errorf("%w: %s", grpcbuild.ErrInput, usage)
	}
}

type paths []string

// String 业务作用：使调用参数在标准 flag 接口中以固定文件顺序呈现。
// 参数说明: 无。
// 返回：文件声明的顺序列表。
func (p *paths) String() string {
	return strings.Join(*p, ", ")
}

// Set 业务作用：为重复使用的 proto 或 include 选项保留调用者指定的路径。
// 参数说明：
// - path：本次显式文件或目录声明。
// 返回：输入在预算内时添加一项，越界时保持现有集合。
func (p *paths) Set(path string) error {
	if path == "" || len(*p) >= grpcbuild.MaxProtoFiles {
		return grpcbuild.ErrInput
	}
	*p = append(*p, path)
	return nil
}

// generate 业务作用：从明确工具和协议生成一个已审核的完整 ZIP，并保证使用者不会读到半完成制品。
// 参数说明：
// - ctx：CLI 的取消来源。
// - args：本次生成的工具、路径及宿主预算。
// 返回：完整归档写到新目标后成功。基准不兼容、工具不匹配及输出失败停止发布。
func generate(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("generate", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	var opts grpcbuild.GoOptions
	var protos, includes paths
	var output, baseline string
	flags.StringVar(&opts.Compile.Protoc, "protoc", "", "")
	flags.StringVar(&opts.Compile.Version, "protoc-version", "", "")
	flags.StringVar(&opts.Protobuf.Path, "go-plugin", "", "")
	flags.StringVar(&opts.Protobuf.Version, "go-plugin-version", "", "")
	flags.StringVar(&opts.GRPC.Path, "grpc-plugin", "", "")
	flags.StringVar(&opts.GRPC.Version, "grpc-plugin-version", "", "")
	flags.StringVar(&opts.Module, "module", "", "")
	flags.StringVar(&output, "out", "", "")
	flags.StringVar(&baseline, "baseline", "", "")
	flags.DurationVar(&opts.Compile.Timeout, "timeout", time.Minute, "")
	flags.Var(&protos, "proto", "")
	flags.Var(&includes, "include", "")
	if flags.Parse(args) != nil || flags.NArg() != 0 || output == "" || opts.Compile.Timeout <= 0 || opts.Compile.Timeout > time.Hour {
		return grpcbuild.ErrInput
	}
	opts.Compile.Protos, opts.Compile.IncludeDirs = protos, includes
	if baseline != "" {
		payload, err := loadDescriptor(baseline)
		if err != nil {
			return err
		}
		opts.Compile.Baseline = payload
	}
	budget, stop := context.WithTimeout(ctx, opts.Compile.Timeout)
	defer stop()
	artifact, err := grpcbuild.GenerateGo(budget, opts)
	if err != nil {
		return err
	}
	return artifact.WriteArchive(budget, output)
}

// check 业务作用：独立审核本地候选 descriptor 是否保持原审批的 protobuf 与 RPC 合同。
// 参数说明：
// - args：显式基准及候选路径。
// 返回：两个完整文件兼容时成功，其余返回稳定兼容或输入错误。
func check(args []string) error {
	flags := flag.NewFlagSet("check", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	baseline := flags.String("baseline", "", "")
	candidate := flags.String("candidate", "", "")
	if flags.Parse(args) != nil || flags.NArg() != 0 || *baseline == "" || *candidate == "" {
		return grpcbuild.ErrInput
	}
	old, err := loadDescriptor(*baseline)
	if err != nil {
		return err
	}
	next, err := loadDescriptor(*candidate)
	if err != nil {
		return err
	}
	return grpcbuild.CheckDescriptorCompatibility(old, next)
}

// loadDescriptor 业务作用：只读取明确选择的本地有界描述符文件，避免错误时回显材料。
// 参数说明：
// - path：本次检查或生成的目标文件。
// 返回：有限完整二进制数据。文件不是普通文件、内容空或超限时拒绝。
func loadDescriptor(path string) ([]byte, error) {
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() == 0 || info.Size() > grpcbuild.MaxDescriptorBytes {
		return nil, grpcbuild.ErrDescriptor
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, grpcbuild.ErrDescriptor
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, grpcbuild.MaxDescriptorBytes+1))
	if err != nil || len(raw) == 0 || len(raw) > grpcbuild.MaxDescriptorBytes {
		return nil, grpcbuild.ErrDescriptor
	}
	return raw, nil
}
