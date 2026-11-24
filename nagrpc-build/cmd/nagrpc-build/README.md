# nagrpc-build 命令行

本地生成使用已经准备好的构建工具。每个插件版本参数采用对应工具的完整 `--version` 输出。业务 proto 的 `go_package` 要落在目标 module 内。

```sh
go run nasa/nagrpc-build/cmd/nagrpc-build generate \
  -protoc "$PROTOC" -protoc-version "$PROTOC_VERSION" \
  -go-plugin "$PROTOC_GEN_GO" -go-plugin-version "$GO_PLUGIN_VERSION" \
  -grpc-plugin "$PROTOC_GEN_GO_GRPC" -grpc-plugin-version "$GRPC_PLUGIN_VERSION" \
  -module example.org/orders -include proto -proto proto/orders.proto \
  -out orders-protocol.zip
```

可重复使用 `-include` 和 `-proto`。已有审批基准时添加 `-baseline approved.descriptor.bin`。生成成功后，ZIP 内含 module 相对路径的 Go 源、`nagrpc.descriptor.bin` 与 `nagrpc.descriptor.sha256`。将生成源码解包到应用 module 中，为标准 grpc-go 客户端和 [nagrpc](../../../nagrpc/README.md) 服务提供类型。

```sh
go run nasa/nagrpc-build/cmd/nagrpc-build check \
  -baseline approved.descriptor.bin -candidate nagrpc.descriptor.bin
```

检查成功时进程退出为零。编译、协议兼容或发布失效时返回非零状态。目标已有文件时保留原制品。
