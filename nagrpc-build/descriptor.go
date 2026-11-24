package nagrpc_build

import (
	"crypto/sha256"
	"errors"
	"io/fs"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
)

const (
	MaxDescriptorBytes = 16 << 20
	MaxProtoFiles      = 256
	MaxServices        = 64
	MaxMethods         = 256
	MaxServiceMethods  = 128
)

var ErrDescriptor = errors.New("nagrpc-build: invalid or oversized descriptor")

// Method 描述生成的完整 gRPC 路径、输入输出身份及消息流形状。
type Method struct {
	Path            string
	Input           string
	Output          string
	ClientStreaming bool
	ServerStreaming bool
}

// Service 描述经过审核的 protobuf 服务与生成文件来源。
type Service struct {
	Name    string
	File    string
	Methods []Method
}

// Descriptor 持有完整 descriptor set 的不可变副本、内容摘要及 gRPC 目录。
type Descriptor struct {
	data     []byte
	digest   [sha256.Size]byte
	services []Service
	files    *protoregistry.Files
}

// ParseDescriptor 业务作用：验证完整 protobuf 文件集合及真实 RPC 身份后冻结原始协议字节。
// 参数说明：
// - data：带完整导入文件的原 descriptor set，调用期间不得并发修改。
// 返回：只读协议证据。无效包、依赖缺失、对象冲突与规模超限拒绝。
func ParseDescriptor(data []byte) (*Descriptor, error) {
	set, err := decodeDescriptor(data)
	if err != nil {
		return nil, err
	}
	files, err := protodesc.NewFiles(set)
	if err != nil {
		// 不完整依赖或模糊类型不能授予生成物的 RPC 身份。
		return nil, ErrDescriptor
	}
	var services []Service
	files.RangeFiles(func(file protoreflect.FileDescriptor) bool {
		for sv := range file.Services().Len() {
			service := file.Services().Get(sv)
			entry := Service{
				Name:    string(service.FullName()),
				File:    file.Path(),
				Methods: make([]Method, 0, service.Methods().Len()),
			}
			for md := range service.Methods().Len() {
				method := service.Methods().Get(md)
				entry.Methods = append(entry.Methods, Method{
					Path:            "/" + entry.Name + "/" + string(method.Name()),
					Input:           string(method.Input().FullName()),
					Output:          string(method.Output().FullName()),
					ClientStreaming: method.IsStreamingClient(),
					ServerStreaming: method.IsStreamingServer(),
				})
			}
			slices.SortFunc(entry.Methods, func(a, b Method) int {
				return strings.Compare(a.Path, b.Path)
			})
			services = append(services, entry)
		}
		return true
	})
	slices.SortFunc(services, func(a, b Service) int {
		return strings.Compare(a.Name, b.Name)
	})
	return &Descriptor{
		data:     slices.Clone(data),
		digest:   sha256.Sum256(data),
		services: services,
		files:    files,
	}, nil
}

// decodeDescriptor 业务作用：在解析和语义链接前限制 descriptor 文件、服务、方法及递归规模。
// 参数说明：
// - data：待验的有限 protobuf 编码。
// 返回：结构有界的完整文档，空包、文件路径冲突和超限拒绝，依赖链接由调用方审核。
func decodeDescriptor(data []byte) (*descriptorpb.FileDescriptorSet, error) {
	if len(data) == 0 || len(data) > MaxDescriptorBytes {
		return nil, ErrDescriptor
	}
	var set descriptorpb.FileDescriptorSet
	options := proto.UnmarshalOptions{
		RecursionLimit: 128,
	}
	if options.Unmarshal(data, &set) != nil || len(set.File) == 0 || len(set.File) > MaxProtoFiles {
		return nil, ErrDescriptor
	}
	paths := make(map[string]struct{}, len(set.File))
	services, methods := 0, 0
	for _, file := range set.File {
		path, pkg := file.GetName(), file.GetPackage()
		if _, exists := paths[path]; exists || !descriptorPath(path) || len(pkg) > 256 || !protoreflect.FullName(pkg).IsValid() {
			return nil, ErrDescriptor
		}
		paths[path] = struct{}{}
		for _, service := range file.GetService() {
			name := service.GetName()
			services++
			methods += len(service.GetMethod())
			if services > MaxServices || methods > MaxMethods || len(service.GetMethod()) > MaxServiceMethods ||
				len(name) > 128 || len(pkg)+1+len(name) > 256 || !protoreflect.Name(name).IsValid() {
				return nil, ErrDescriptor
			}
			for _, method := range service.GetMethod() {
				if len(method.GetName()) > 128 || !protoreflect.Name(method.GetName()).IsValid() {
					return nil, ErrDescriptor
				}
			}
		}
	}
	return &set, nil
}

// descriptorPath 业务作用：限制描述符文件身份为独立于宿主目录的有效相对 proto 路径。
// 参数说明：
// - path：编译器写入 descriptor 的原文件名。
// 返回：有效、可区分的规范相对路径时为 true。
func descriptorPath(path string) bool {
	return len(path) <= 1024 && fs.ValidPath(path) && strings.HasSuffix(path, ".proto") &&
		!strings.ContainsAny(path, "\\:\x00")
}

// Bytes 业务作用：将协同生成的描述符交给反射、归档或后续兼容验收。
// 参数说明: 无。
// 返回：原数据的独立副本，调用方修改不影响构建证据。
func (d *Descriptor) Bytes() []byte {
	if d == nil {
		return nil
	}
	return slices.Clone(d.data)
}

// SHA256 业务作用：为生成代码、制品和部署比对提供同一原 descriptor 的内容身份。
// 参数说明: 无。
// 返回：原始字节的 SHA-256；未审核凭据返回零值。
func (d *Descriptor) SHA256() [sha256.Size]byte {
	if d == nil {
		return [sha256.Size]byte{}
	}
	return d.digest
}

// Services 业务作用：向构建者交付按名称排序的真实服务及方法形状。
// 参数说明: 无。
// 返回：独立目录副本，修改其中的方法切片不会影响已审核协议。
func (d *Descriptor) Services() []Service {
	if d == nil {
		return nil
	}
	result := slices.Clone(d.services)
	for i := range result {
		result[i].Methods = slices.Clone(result[i].Methods)
	}
	return result
}
