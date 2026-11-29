# naobject

## 有界 S3 对象存储

`NewS3ObjectStore(ctx, options)` 为一个显式 S3 bucket 创建独占签名客户端。用 `DefaultS3ObjectOptions` 提供端点、bucket、签名区域及 `nasecret.SecretBytes` 凭据。默认单次期限为 10 秒、单对象容量为 16 MiB，最大容量为 256 MiB。端点支持 path-style 和部署路径前缀，远程地址使用 HTTPS。通过 `HealthCheck` 实际验证 bucket 可访问。

`NewObjectKey` 接受不含空段和点路径段的相对 key。`Put` 写入完整对象及 SHA-256 元数据，`CreateOnly` 由服务端原子判定原键是否存在。`Get` 限界读取正文并校验摘要，`Head` 只查询长度与元数据，`Delete` 保留幂等结果。缺失摘要默认拒绝，存在摘要时始终验证正文。ETag 只作为服务端元数据返回。

连接关闭前先停止新调用并等待已接纳请求释放实际响应，然后清理池和私有凭据副本。失败或取消可能发生在远端写入之后，调用方应按稳定 key 核对实际状态。

`MetricsSnapshot()` 读取单池累计事实。`NewObjectStoreMetricsReader(stores...)` 将多个池汇总为一份 [指标读者](../nametrics-core/README.md)，可交给 [Prometheus HTTP 入口](../nametrics-http/README.md)。`naobject_requests_total` 按对象动作和固定结局计数，`naobject_request_duration_seconds` 记录完整返回的调用，`naobject_transferred_bytes_total` 只计确认成功的上传和下载正文。bucket 探测独立于对象动作。调用方取消只计入请求结局，连接池自身超时计为传输失败。

## 文件上传与分片

提供 S3 上传、本地文件上传、分片暂存/合并、图片处理与视频取帧。导入 `nasa/naobject`，通过 `UploadFile` 统一上传入口。

## 架构与初始化

`NewNasaNfs(config, store)` 写宿主文件系统；`NewNasaAwsS3(config, s3config, client, store, nfs)` 使用注入的 AWS SDK S3 client，nfs 可供视频取帧流程使用。分片状态由 `ChunkStore` 管理，`NewRedisChunkStore` 适配宿主 Redis client。

S3 adapter 的 `Init()` 处理已有分片配置和恢复清理，构造成功本身不证明 bucket 权限、网络或分片状态可用。不要因业务重试而无条件重新创建 multipart upload。

## 配置与使用

`Upload(ctx, data, filename, prefixPath, postfixPath, prefixName)` 和 `UploadParam` 上传完整内容；`ChunkUpload` 登记分片，`ChunkUploadedNumbers` 查询进度，`ChunkMerge` 合并。

S3 分片总数为 1 至 10,000，首片出站前固定总数，所有非末尾分片至少为 5 MiB。合并只接受原计划中从 1 到总片数的规范序号与有效 ETag。若历史上传缺少原总数，先按已有的远端上传身份对账。分片请求未取得明确回执时，已确认的上传身份和先前分片继续保留。

磁盘暂存按实际 S3 后端、bucket、对象 key、uploadId 和物理序号隔离。暂存目录由宿主控制。同一暂存序号再次提交时核对原内容后才上传，派生读取和合并清理沿用原暂存身份。旧布局的文件需按实际远端上传对账后重新暂存所需原片。

需在不同进程接续远端 multipart 创建时，可用 `NewS3MultipartSessions` 配置共用持久 Redis、固定 S3 后端、独占 bucket 前缀和每次上传的容量。宿主授权租户后，`NewPlan` 固定上传 ID、文件名、各片长度和 SHA-256、整对象 SHA-256。各副本使用原声明重建，`Begin` 返回固定对象 key 和原 S3 `uploadId`。

`Begin` 先持久登记原目标才发送创建请求。回包丢失时再次调用 `Begin`，它从同一前缀查证唯一精确匹配的会话。列表为空或不完整时保留未知，多个精确候选进入待核查状态。该前缀写权限应只授予此会话入口，并为其配置查询 multipart 的权限。Redis 需持久化且保留原记录，宿主应保存重建上传的原声明。

会话入口用于支持 SHA-256 分片校验和精确前缀查读的通用 bucket。注入的客户端和网络路由应固定到同一后端。创建调用关闭 SDK 重试，自定义传输也须避免重定向或再次发送写请求。

`PutPart` 用原计划确认该序号的正文长度和 SHA-256，再由 S3 校验接收内容。回包丢失后，提交相同的分片可通过 `ListParts` 核对原 uploadId 上的序号、长度、SHA-256 和 ETag。已确认的 ETag 从 Redis 直接重用。实际分片缺失或不符时保留未知，不重新写入该序号。

首次调用 `Complete` 时提供原文件的顺序读取流。会话校验每片与整对象 SHA-256，冻结完整有序的 ETag 后以 `If-None-Match: *` 发布对象。读回复验绑定的上传身份、总长度及正文 SHA-256，再持久保存含 ETag 和可用版本的回执。发布已开始或完成时可以传入空读取流，从原远端目标或持久回执接续。结局待查时保留原分片回执，完成确认后释放分片记录。

`Retire` 停止活跃会话的新片和发布资格，在确认在途写入已退出后中止原 uploadId。完成回执要求远端会话和已发布对象都缺席。远端回包丢失可以按原计划再次查证，确认后的退役回执继续保留原身份。进入发布的会话沿用 `Complete` 的结果查证。

NFS 分片使用从 1 到总片数的规范十进制序号。同一上传计划中的各片使用一致的总数。合并前读取缓存序号，只有序号列表完整覆盖原计划时才开始写目标文件。

NFS 单文件 `Upload` 使用宿主指定的非空根目录和根内业务子目录。图片转换先于目标分配，完整文件在目标文件系统的私有目录写入并同步，再独占链接到正式名称。同名时最多尝试 1,024 个候选，已有对象保留原内容。若发布后目录同步失败，返回可核对的相对路径和错误。

Redis 分片缓存一次确认 NFS 的总片数、目标位置和新片正文。同一序号的原字节可以重投，重复确认沿用当前保留期限。自定义 `ChunkStore` 的宿主需串行化同一上传计划的写入。

NFS 在目标所在文件系统的私有目录写入并同步全部分片，关闭暂存后通过独占文件链接发布目标。读取失败、掉片或请求取消时撤销该次暂存。发布后清理源片或生成派生帧失败时，完整主文件仍然存在。

需要独立续传同名文件时，使用 `NewNFSChunkSessions` 固定存储命名空间、片数、字节容量与保留期。`NewPlan` 绑定受信租户、上传 ID、相对目标目录、文件名、每片长度和 SHA-256，以及完整对象 SHA-256。各副本用相同声明重建计划，调用 `Put` 写入指定原片，再通过 `Uploaded` 读取实际序号。复用上传 ID 时配置和内容须匹配原计划。

完整上传使用 `NewNFSChunkPublisher` 将会话绑定到宿主持有的 `os.Root`。各副本共用同一存储卷和 Redis 会话，卷标识随卷保存。`Publish` 在冻结原卷和目标后逐片复验并比对整对象摘要，独占发布，然后同步目标路径并确认完成回执。遇到回包丢失，用同一计划调用 `Publish`，从原卷和文件内容核对相同路径。完成后清理原分片，保留精简完成凭据；发布结局待确认时保留源片用于恢复。

`OssConfig` 控制分片缓存位置、保留时间、图片压缩和视频类型。`S3Config` 控制 `Schema`、`Endpoint`、`BucketName`、`Domain`、`ChunkPath` 和 `PublicRead`。认证和 SDK 重试由注入客户端负责。JSON 解码会应用对应配置默认值，直接构造 Go 零值不等于同样的默认配置。

整对象上传和新建 multipart 默认沿用 bucket 权限策略并省略 ACL。启用 `S3Config.PublicRead` 会向后端申请 `public-read`，仅用于允许该 ACL 的 bucket，实际访问仍由后端权限策略决定。已建立的 multipart 会话沿用其创建时的访问策略。

明确设置受控 ChunkPath、目标目录和生命周期。视频取帧依赖宿主可执行的 `ffmpeg`，其 CPU、进程和磁盘使用由宿主限制。图片边界见 [naimg](../naimg/README.md)。

## 安全和失败边界

宿主负责校验租户与写权限，从受信配置提供根和对象前缀，限制上传字节、分片数、并发、暂存总量和缓存期限。NFS 单文件入口将目标路径解析限定在打开的根内。仍使用旧分片或派生接口时，由宿主校验业务目录与文件名。

SDK 超时可能发生在服务端已经写入之后；错误不证明对象不存在。完整上传、分片元数据和业务 SQL 不组成一个事务，应保留稳定对象身份并查证实际状态。自动清理可能删除超期暂存，不能把它作为业务提交确认。

## 生命周期与观测

文件上传宿主等待上传和清理任务结束，再关闭 Redis 与 S3 依赖。观察返回的 OssError、分片进度、SDK 延迟和磁盘、对象存储使用量。日志中避免暴露路径和外部身份。

[部署](../docs/deployment.md)
