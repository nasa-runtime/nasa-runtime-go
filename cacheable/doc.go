// Package cacheable 提供本地与 Redis 缓存、分组字段缓存及显式失效。
// 缓存是可丢失副本，不承担事务幂等或授权事实。正 TTL 的 GroupedCache 回填原子安装字段过期，
// 启动能力通过 PrepareGroupedCache 探测；普通全局缓存和广播不自动纳入应用生命周期。
// ManagedGroupedCache 提供执行/等待容量、独立取消、结果副本和真实排干，不能强制终止不协作的 loader。
// CacheLayer 同样管理扁平 L2 的执行、等待和关闭，TTL 构造时校验，原始 key/value 不增加信封。
// 独立 L2 关闭不等于其它缓存实例已退出，已发出的 Redis 写入仍可能成功。
// CacheRuntime 与 CacheScene 组合独立两层实例，固定类型和刷新策略，整体关闭等待两层真实责任。
// ApplyInvalidation 在有限注册表内删除同物理 key 的全部本地场景副本，不删除 L2 或重发广播。
// StartCacheRuntime 或 Init 显式安装相同受管全局两层入口，Cached 固定场景合同并交付独立值。
// CloseCache 等待两层真实责任后才释放槽位，超时不允许覆盖旧实例；Init 成功后移交 L2 关闭权。
// LocalCache 与 LocalScene 提供独立纯本地存取、类型/TTL 合同、共享存储及回源预算、独立 JSON 解码值。
// 软刷新只有触发者可同步等待，失败退避不延长硬过期；来源数据年龄仍由业务协议定义。
// 本地删除撤销原写入回填权，真实执行结束才释放票据；此门禁不能撤销 L2 或其它节点的迟到写入。
// InvalidationPublisher 提供有界 JSON 广播及发布票据；Redis 确认不是远端失效完成证明。
// InvalidationSubscriber 确认首次订阅，观察当前连接并排干有限回调；LocalCache.Invalidate 可作显式接收适配。
// StartBroadcast 组合有界全局广播并返回可重复关闭的 owner，失败准备回收后可重试，不接管全局 L1 加载。
// Redis 客户端由宿主拥有，调用方负责 key 隔离、未受管入口的回源容量和依赖关闭顺序。
package cacheable
