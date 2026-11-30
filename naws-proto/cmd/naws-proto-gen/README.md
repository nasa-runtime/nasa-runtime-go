# naws-proto-gen

为 Go 业务结构体生成长连接协议的 `Encode` 和 `Decode` 方法。把 `-type` 设为当前源文件中的非泛型具名结构，字段用 `proto` 标记各自的协议 tag。

```sh
go run nasa/naws-proto/cmd/naws-proto-gen \
  -source reading.go -type Reading -out reading_protocol.go
```

由 `go generate` 执行时，`-source` 默认使用 `GOFILE`。输出必须与源文件同目录。生成文件继承源码显式声明的构建条件，GOOS 或 GOARCH 文件名后缀由输出路径保留。部署方可用 `-runtime` 指定提供相同协议接口的导入路径。

字段和标签验证通过后才发布完整源码。同一类型的生成文件可更新，其他目标文件保留原样。读取现有文件的归属标志失败时，命令会保留原文件并报告读取错误。支持的字段种类、模式和 JSON 约定见 [业务结构体协议](../../README.md#生成业务结构体协议)。
