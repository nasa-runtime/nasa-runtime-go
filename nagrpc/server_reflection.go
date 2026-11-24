package nagrpc

import (
	"errors"
	"slices"

	"google.golang.org/grpc"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"
	reflectionpb "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

const (
	maxReflectionFiles      = 256
	maxReflectionBytes      = 8 << 20
	maxReflectionFileVisits = 4096
)

var ErrReflection = errors.New("nagrpc: invalid reflection descriptors or configuration")

type reflectionPlan struct {
	files      *protoregistry.Files
	extensions *protoregistry.Types
}

type extensionNamespace interface {
	Extensions() protoreflect.ExtensionDescriptors
	Messages() protoreflect.MessageDescriptors
}

// prepareReflection 业务作用：为当前业务路由、health 和标准 v1 反射构建独立可见的生成描述目录。
// 参数说明：
// - services：已经冻结的本监听器业务服务及其真实方法路由。
// 返回：冻结的文件与扩展解析表；生成元数据不一致、目录不完整或超出预算时拒绝。
func prepareReflection(services []registeredService) (*reflectionPlan, error) {
	visible := map[protoreflect.FullName]struct{}{
		protoreflect.FullName(healthpb.Health_ServiceDesc.ServiceName):               {},
		protoreflect.FullName(reflectionpb.ServerReflection_ServiceDesc.ServiceName): {},
	}
	pending := []protoreflect.FileDescriptor{
		healthpb.File_grpc_health_v1_health_proto,
		reflectionpb.File_grpc_reflection_v1_reflection_proto,
	}
	rootPaths := make(map[string]struct{}, len(services))
	for _, service := range services {
		name := protoreflect.FullName(service.descriptor.ServiceName)
		symbol, err := protoregistry.GlobalFiles.FindDescriptorByName(name)
		schema, ok := symbol.(protoreflect.ServiceDescriptor)
		// 先校验 schema 与真实路由具备相同身份，避免广告无法调用的方法或发布错误文件。
		if err != nil || !ok || !matchesReflectionService(service.descriptor, schema) {
			return nil, ErrReflection
		}
		visible[name] = struct{}{}
		file := schema.ParentFile()
		if _, alreadyRoot := rootPaths[file.Path()]; !alreadyRoot {
			rootPaths[file.Path()] = struct{}{}
			pending = append(pending, file)
		}
	}

	encoded := &descriptorpb.FileDescriptorSet{}
	seen := make(map[string]struct{})
	remaining := maxReflectionBytes
	visits := maxReflectionFileVisits
	for len(pending) > 0 {
		last := len(pending) - 1
		file := pending[last]
		pending = pending[:last]
		visits--
		// grpc-go 可沿不同路径重复访问同一依赖，准备期也核算这些访问，约束每次文件查询的工作量。
		if visits < 0 || file == nil || file.IsPlaceholder() {
			return nil, ErrReflection
		}
		imports := file.Imports()
		for i := range imports.Len() {
			pending = append(pending, imports.Get(i).FileDescriptor)
		}
		if _, ok := seen[file.Path()]; ok {
			continue
		}
		if len(seen) == maxReflectionFiles {
			return nil, ErrReflection
		}
		seen[file.Path()] = struct{}{}
		data := protodesc.ToFileDescriptorProto(file)
		// 反射既能按符号也能按文件查找。两种入口共用裁剪后的 schema，避免绕过服务可见范围。
		data.Service = slices.DeleteFunc(data.Service, func(service *descriptorpb.ServiceDescriptorProto) bool {
			_, allowed := visible[file.Package().Append(protoreflect.Name(service.GetName()))]
			return !allowed
		})
		data.SourceCodeInfo = nil
		remaining -= proto.Size(data)
		if remaining < 0 {
			return nil, ErrReflection
		}
		encoded.File = append(encoded.File, data)
	}
	files, err := protodesc.NewFiles(encoded)
	if err != nil {
		return nil, ErrReflection
	}
	extensions := &protoregistry.Types{}
	var extensionErr error
	files.RangeFiles(func(file protoreflect.FileDescriptor) bool {
		extensionErr = registerReflectionExtensions(extensions, file)
		return extensionErr == nil
	})
	if extensionErr != nil {
		return nil, ErrReflection
	}
	return &reflectionPlan{
		files:      files,
		extensions: extensions,
	}, nil
}

// matchesReflectionService 业务作用：确保生成描述的文件、方法与流形状都投影真实调用边界。
// 参数说明：
// - routes：本监听器通过验证并冻结的生成路由。
// - schema：由 protobuf 注册表定位的同名服务描述。
// 返回：文件及全部方法形状相符时返回 true，任一缺失或不符时返回 false。
func matchesReflectionService(routes grpc.ServiceDesc, schema protoreflect.ServiceDescriptor) bool {
	path, ok := routes.Metadata.(string)
	methods := schema.Methods()
	if !ok || path != schema.ParentFile().Path() || len(routes.Methods)+len(routes.Streams) != methods.Len() {
		return false
	}
	for _, method := range routes.Methods {
		descriptor := methods.ByName(protoreflect.Name(method.MethodName))
		if descriptor == nil || descriptor.IsStreamingClient() || descriptor.IsStreamingServer() {
			return false
		}
	}
	for _, stream := range routes.Streams {
		descriptor := methods.ByName(protoreflect.Name(stream.StreamName))
		if descriptor == nil || descriptor.IsStreamingClient() != stream.ClientStreams || descriptor.IsStreamingServer() != stream.ServerStreams {
			return false
		}
	}
	return true
}

// registerReflectionExtensions 业务作用：将允许文件的顶层及嵌套扩展注册到监听器自己的解析表。
// 参数说明：
// - types：当前监听器独立类型注册表。
// - source：已裁剪文件或其嵌套消息的描述命名域。
// 返回：完整登记成功时返回 nil，名称或字段号有歧义时返回登记失败。
func registerReflectionExtensions(types *protoregistry.Types, source extensionNamespace) error {
	extensions := source.Extensions()
	for i := range extensions.Len() {
		if err := types.RegisterExtension(dynamicpb.NewExtensionType(extensions.Get(i))); err != nil {
			return err
		}
	}
	messages := source.Messages()
	for i := range messages.Len() {
		if err := registerReflectionExtensions(types, messages.Get(i)); err != nil {
			return err
		}
	}
	return nil
}

// register 业务作用：把标准 v1 反射绑定到实际服务目录和本监听器的描述与扩展闭包。
// 参数说明：
// - rpc：已经装配业务和 health 的 gRPC 传输 owner。
// 返回：完成标准 v1 双向流注册，由同一传输预算及排干统一受理。
func (p *reflectionPlan) register(rpc *grpc.Server) {
	reflectionpb.RegisterServerReflectionServer(rpc, reflection.NewServerV1(reflection.ServerOptions{
		Services:           rpc,
		DescriptorResolver: p.files,
		ExtensionResolver:  p.extensions,
	}))
}
