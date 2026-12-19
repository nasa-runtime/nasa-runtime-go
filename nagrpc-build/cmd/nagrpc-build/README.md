# nagrpc-build 命令行

本地生成使用已经准备好的构建工具。工具路径使用绝对路径，业务 proto 的 `go_package` 要落在目标 module 内。

| 参数 | 工具的 `--version` 输出示例 | 传入的值 |
| --- | --- | --- |
| `-protoc-version` | `libprotoc 36.2` | `36.2` |
| `-go-plugin-version` | `protoc-gen-go v1.36.12` | `protoc-gen-go v1.36.12` |
| `-grpc-plugin-version` | `protoc-gen-go-grpc 1.5.1` | `protoc-gen-go-grpc 1.5.1` |

编译器只传版本号，命令会自动补上 `libprotoc ` 前缀。两个插件都传完整版本行，保留工具名和中间的空格。下例固定期望版本，生成前会校验实际工具。

```sh
go run nasa/nagrpc-build/cmd/nagrpc-build generate \
  -protoc "$PROTOC" -protoc-version 36.2 \
  -go-plugin "$PROTOC_GEN_GO" -go-plugin-version "protoc-gen-go v1.36.12" \
  -grpc-plugin "$PROTOC_GEN_GO_GRPC" -grpc-plugin-version "protoc-gen-go-grpc 1.5.1" \
  -module example.org/orders -include proto -proto proto/orders.proto \
  -out orders-protocol.zip
```

可重复使用 `-include` 和 `-proto`。已有审批基准时添加 `-baseline approved.descriptor.bin`。生成成功后，ZIP 内含 module 相对路径的 Go 源、`nagrpc.descriptor.bin` 与 `nagrpc.descriptor.sha256`。将生成源码解包到应用 module 中，为标准 grpc-go 客户端和 [nagrpc](../../../nagrpc/README.md) 服务提供类型。

```sh
go run nasa/nagrpc-build/cmd/nagrpc-build check \
  -baseline approved.descriptor.bin -candidate nagrpc.descriptor.bin
```

检查成功时进程退出为零。编译、协议兼容或发布失效时返回非零状态。目标已有文件时保留原制品。
