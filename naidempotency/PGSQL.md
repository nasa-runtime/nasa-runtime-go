# PostgreSQL持久幂等

`NewPostgreSQLIdempotencyStore(ctx, config)`把幂等占位、业务SQL与响应完成绑定到同一个`natx.Source`事务域。事务外调用各自使用REQUIRED事务，只在提交确认后交付裁决。MySQL、PostgreSQL和Redis是独立的物理存储，不能通过相同接口获得跨库原子性。

## 来源与初始化

宿主使用`github.com/lib/pq`或`github.com/jackc/pgx/v5/stdlib`配置`*sql.DB`的容量、TLS、连接寿命和网络期限，再创建命名`natx.Source`。迁移先执行`PostgreSQLSchema`或等价DDL，构造器只读核对已存在的结构，不建表、不修改权限、不关闭借入池。

```go
store, err := naidempotency.NewPostgreSQLIdempotencyStore(ctx, naidempotency.PostgreSQLConfig{
    Source: source,
    MaxOperations: 32,
    MaxResponseBytes: 64 << 10,
    AllowedHeaders: []string{"content-type", "x-result"},
})
if err != nil {
    return err
}
```

来源必须保持原Identity代际和REQUIRED语义；不接受动态换池、同名替代或其它驱动。MaxOperations为1至1024，覆盖真实来源运行、SQL、提交或回滚、响应解码和最终日志；满时立即ErrCapacity。来源的事务容量另行约束全部调用者。store没有独立Close、全局安装或后台任务。

受管应用可在依赖组件Prepare中查找`Handle[napp.SQLTransactions]`，通过`napp.BindSQLTransactions(ctx, handle)`取得SQLTransactionBinding，再作为Source传入。绑定每次Run重新借用原句柄，Conn复验原事务，退役后拒绝新调用，不转向同名新应用。store可按精确IdempotencyStore接口登记，由消费者在Handle.Use内同步使用；禁止把借用中的原SQLTransactions保存到长期对象。停止时先关闭业务准入、等待实际工作和资源借用，再关闭SQL来源及独占池；观察超时不能代替真实排干。详见[napp资源与SQL生命周期](../napp/README.md)。

## schema与持久身份

运行SQL固定访问`public.idempotency_record_v2`，不受会话search_path影响。共享参与者必须绑定同一schema、字段和时间语义。四段身份使用`TEXT COLLATE "C"`，非空、合法UTF-8且不含NUL；tenant最多128字节，其余三段各190字节。不trim、不改变大小写、不归一化Unicode，尾空格也属于身份。

表包含14个固定字段：四段身份、32字节fingerprint、16字节lease、正BIGINT generation、SMALLINT state、INTEGER status、BYTEA body/headers，以及BIGINT lease_expires_at_ms/created_at_ms/updated_at_ms。状态0为在途、1为完成；时间以数据库clock_timestamp计算Unix epoch毫秒，不依赖会话时区。generation初始1，接管时递增，溢出由数据库拒绝，不回绕。

启动检查要求UTF8数据库、永久普通表、无继承父子关系、无RLS或强制RLS，核对完整字段类型、可空性、身份C排序，以及名为`idempotency_record_v2_pkey`的有效、非延迟四段主键和原顺序。它不完整审计CHECK、DEFAULT、触发器或数据库权限；宿主迁移仍须保证PostgreSQLSchema的完整合同。运行期间不得更改已验证结构或安装改写所有权语义的触发器、规则或权限策略。

store没有持久记录数配额、自动清理或完成记录TTL。宿主管理表规模、磁盘、权限、备份和去重窗口；删除证据不能证明业务可以安全重复执行。

## 事务与所有权

INSERT仅用`ON CONFLICT ON CONSTRAINT idempotency_record_v2_pkey DO NOTHING`处理目标主键竞争。其它唯一约束、死锁、序列化或连接错误保留原失败证据，不转换为重复成功，不自动重跑。

| 记录 | Begin裁决 |
| --- | --- |
| 目标主键插入成功 | FirstExecution |
| 同指纹在途，五分钟期限已过且原子接管成功 | FirstExecution，新lease和递增generation |
| 同指纹在途，未取得接管权 | ConcurrentInFlight |
| 同指纹完成，响应符合固定策略 | Replay |
| 不同指纹，包括原记录已过期 | FingerprintConflict |

既有记录使用同事务FOR UPDATE读取。Complete和Abort必须同时匹配在途态、原指纹、原lease和合法generation；旧lease不能覆盖或删除接管者。期限到达只是允许竞争接管，不撤销尚未被接管的令牌，不取消旧业务，也不能隔离数据库以外的副作用。业务须使用唯一约束、原事务或真正的数据面fencing保护。

强幂等应在一个source.Run中依次Begin、全部业务SQL、Complete；每次都必须检查四种裁决和bool。Complete/Abort的false是所有权业务结果，不自动触发回滚；宿主须明确拒绝失权后的业务提交。参数、响应、容量、来源或SQL错误则使已有环境事务rollback-only，即使错误被忽略也不能提交其中的业务写。已退役来源同样保留这一保护；没有活跃环境事务时不为拒绝另开事务。每次Begin使用全新随机lease。

## 重放与失败

沿用[核心响应策略](README.md)：状态200至599、正文最多1MiB、显式小写header白名单、最多32项且名称和值合计16KiB，拒绝凭据、连接控制及content-length。header使用共享`[{"name":"...","value":"..."}]`字节JSON，保留重复项和顺序；空header存[]，空正文存非NULL空字节。

查询在数据库端先限制body和headers返回量，再验证非NULL、长度、状态、JSON结构及当前策略。损坏、超限或不兼容响应返回ErrPostgreSQLCorrupt，不授予首次执行。不同语言须采用一致的身份和安全响应策略；其它实现允许的状态或header不会自动取得Go重放许可。

ErrPostgreSQLBackend表示操作未确认；固定默认摘要不包含SQL、连接材料、身份、响应或原错误。errors.Is识别分类，errors.As/Unwrap保留[natx提交与回滚证据](../natx/README.md)。可确认的PostgreSQL提交拒绝保留CommitRejected；COMMIT结果无法确认时保留CommitUnknown。错误时Begin交付零裁决，Complete/Abort交付false，均不能据此断言数据库未执行。未知提交须先查明持久业务事实，禁止自动重跑或Abort。

内部诊断借用nalog，固定有界门禁记录失败和恢复，不输出原始错误。状态和事务裁决先于最终观察；实际日志返回前保留操作额度。panic、Goexit或取消不能撤销已提交事实，宿主仍须按真实责任排干。
