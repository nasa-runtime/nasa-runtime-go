# nagrpc-build

`nasa/nagrpc-build` 把 gRPC 的原始 proto、完整描述符、RPC 目录与 SHA-256 绑定为同一次编译的协议证据。服务端反射、发布制品以及部署间比对可使用同一描述符字节。

`CompileDescriptor` 接受宿主平台的 protoc 绝对路径、精确版本号（如 `36.2`，省略 `libprotoc ` 前缀）、proto 文件和导入目录。它在独占目录完成编译，载入完整导入后验证符号和引用。需要标准 protobuf 类型时，将其定义所在目录加入 `IncludeDirs`。直接审核已经生成的描述符时使用 `ParseDescriptor`。两种入口都交付独立的原始字节、SHA-256、完整 gRPC 方法路径和输入输出流形状。

单次审核最多接收 256 个文件、64 个服务、256 个方法和 16 MiB 描述符。工具身份不符、包或导入缺失、重复身份和超限都会拒绝整个制品。

## Go 客户端与服务端

`GenerateGo` 接受显式 `GoOptions.Module` 与两个插件的绝对路径、完整版本输出。标准 `protoc-gen-go` 和 `protoc-gen-go-grpc` 在同一次编译中生成 message、client/server 和完整描述符。业务 proto 的 `go_package` 应落在指定 Go module 中。将同 module 的跨包业务 proto 一起加入 `Protos`，以生成可直接引用的包结构。

生成从 `GoArtifact.Sources` 交付 module 相对路径，从 `GoArtifact.Descriptor` 交付同次协议与摘要。服务端将官方生成的 `*_ServiceDesc` 和对应实现组成 `nagrpc.Service`，交给 [nagrpc 登记](../nagrpc/README.md)或应用的 `RegisterGRPCService`。客户端使用标准 grpc-go 生成接口。

## 协议兼容

用 `CompileOptions.Baseline` 把已批准描述符加入同一次编译验收。已经取得两份描述符时可以独立调用 `CheckDescriptorCompatibility`。审核保留原全限定消息、枚举、服务和方法，以及既有字段的编号、类型、重复性、oneof 和 presence。删除字段或枚举值需保留原名称或编号。RPC 请求、响应类型与流方向必须保持。

兼容错误可通过 `CompatibilityError.Rule` 读取固定的 `GRPC_COMPAT_*` 分类。字段的业务含义、授权范围和迁移由协议所有者独立验证。

使用 [nagrpc-build 命令行](cmd/nagrpc-build/README.md) 或 `GoArtifact.WriteArchive` 发布完整 ZIP。归档将生成源码、完整二进制描述符和对应 SHA-256 放在一起。目标必须为新文件，父目录需支持本地硬链接。
