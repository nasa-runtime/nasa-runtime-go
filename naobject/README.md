# naobject

提供 S3 上传、本地文件上传、分片暂存/合并、图片处理与视频取帧。导入 `nasa/naobject`，通过 `UploadFile` 统一上传入口。

## 架构与初始化

`NewNasaNfs(config, store)` 写宿主文件系统；`NewNasaAwsS3(config, s3config, client, store, nfs)` 使用注入的 AWS SDK S3 client，nfs 可供视频取帧流程使用。分片状态由 `ChunkStore` 管理，`NewRedisChunkStore` 适配宿主 Redis client。

S3 adapter 的 `Init()` 处理已有分片配置和恢复清理，构造成功本身不证明 bucket 权限、网络或分片状态可用。不要因业务重试而无条件重新创建 multipart upload。

## 配置与使用

`Upload(ctx, data, filename, prefixPath, postfixPath, prefixName)` 和 `UploadParam` 上传完整内容；`ChunkUpload` 登记分片，`ChunkUploadedNumbers` 查询进度，`ChunkMerge` 合并。

`OssConfig` 控制分片缓存位置、保留时间、图片压缩和视频类型。`S3Config` 控制 Schema、Endpoint、BucketName、Domain 与 ChunkPath；认证和 SDK 重试由注入客户端负责。JSON 解码会应用对应配置默认值，直接构造 Go 零值不等于同样的默认配置。

明确设置受控 ChunkPath、目标目录和生命周期。视频取帧依赖宿主可执行的 `ffmpeg`，其 CPU、进程和磁盘使用由宿主限制。图片边界见 [naimg](../naimg/README.md)。

## 安全和失败边界

当前接口接受调用方提供的路径与文件名，不是受限对象命名空间或安全文件沙箱。服务端必须校验租户、规范化路径、阻止目录穿越和符号链接逃逸，不将请求路径直接透传。限制上传字节、分片数、并发、暂存总量和缓存期限。

SDK 超时可能发生在服务端已经写入之后；错误不证明对象不存在。完整上传、分片元数据和业务 SQL 不组成一个事务，应保留稳定对象身份并查证实际状态。自动清理可能删除超期暂存，不能把它作为业务提交确认。

## 生命周期与观测

现有 adapter 没有统一 Close/Shutdown 或来源级字节 owner。宿主等待上传与清理任务后再关闭 Redis/S3 依赖，不能套用 Rust 受管 object_stores 的完整关闭合同。观察返回的 OssError、分片进度、SDK 延迟、磁盘/对象存储使用量；错误中路径和外部信息需脱敏。

[部署](../docs/deployment.md)
