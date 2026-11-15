package job

import (
	"encoding/hex"
	"errors"
	"log/slog"
	"strconv"
)

var ErrExecutorDeclaration = errors.New("nadis/job: executor capability declaration rejected")

type ExecutorDeclaration struct {
	state *executorDeclarationState
}

type ExecutorDeclarationDescription struct {
	Qualifier            string
	Namespace            string
	Identity             ExecutorIdentityDescription
	DefinitionName       string
	WorkerName           string
	WorkerKey            string
	ContractRevision     int64
	SchemaID             string
	WireCodecs           string
	Runtime              string
	ImplementationDigest string
	CapabilityDigest     string
	CanonicalDigest      string
	FanoutCapable        bool
	Capacity             int32
	ExpireMillis         int64
}

type executorDeclarationState struct {
	keyspace    *keyspaceState
	config      RuntimeConfig
	identity    *executorIdentityState
	definition  *definitionState
	keys        [6]string
	description ExecutorDeclarationDescription
}

// NewExecutorDeclaration 业务作用：在原私有来源冻结执行器登记所需的Worker合同、容量、失效时长和跨语言摘要，先形成可保留的完整注销坐标。
// 参数说明：
// - identity：显式稳定节点及本次启动身份，不接受空身份或从描述反向构造的材料。
// - definition：原私有Keyspace形成的不可变定义，全部持久数值仍须符合共同精确整数域。
// 返回：只保存数据的不可变声明；来源、身份或数值非法时整体拒绝，无Redis操作。不登记执行器、不证明本地Handler存在，FanoutCapable只表示定义的FANOUT_ONLY角色。
func (p *RuntimeProfile) NewExecutorDeclaration(identity *ExecutorIdentity, definition *Definition) (*ExecutorDeclaration, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	// 没有原私有来源或明确进程身份时不能形成共享登记坐标，相同描述不能被重新绑定。
	if identity == nil || identity.state == nil || definition == nil || definition.state == nil || definition.state.source != s.layout.keyspace {
		return nil, ErrExecutorDeclaration
	}
	d := &definition.state.description
	for _, value := range []int64{
		d.IntervalMillis,
		d.TimeoutMillis,
		d.RetryDelayMillis,
		d.ContractRevision,
		d.FanoutReceiptTimeoutMillis,
		d.DefinitionRevision,
	} {
		// 纯定义的完整int64摘要不代表Lua持久裁决也能精确表示，登记声明必须先限制共同数值域。
		if value < 0 || value > MaxPersistentInteger {
			return nil, ErrExecutorDeclaration
		}
	}
	keyspace := &Keyspace{
		state: s.layout.keyspace,
	}
	registry, err := keyspace.Registry()
	if err != nil {
		return nil, ErrExecutorDeclaration
	}
	executor, err := keyspace.Executor(identity.state.description.ExecutorID)
	if err != nil {
		return nil, ErrExecutorDeclaration
	}
	capability, err := keyspace.Capability(d.WorkerName)
	if err != nil {
		return nil, ErrExecutorDeclaration
	}
	contract, err := keyspace.Contract(d.WorkerName, d.ContractRevision)
	if err != nil {
		return nil, ErrExecutorDeclaration
	}
	implementation := executorMetadataDigest(identity.state.description.ApplicationName + ":go:" + d.Name)
	// 合同摘要沿用原单个拼接字符串的长度前缀，不能改成多字段framing而改变既有跨语言字节。
	canonical := executorMetadataDigest(d.WorkerName + ":" + strconv.FormatInt(d.ContractRevision, 10) + ":" + d.SchemaID + ":" + d.WireCodecs)
	config := s.description.Config
	return &ExecutorDeclaration{
		state: &executorDeclarationState{
			keyspace:   s.layout.keyspace,
			config:     config,
			identity:   identity.state,
			definition: definition.state,
			keys: [6]string{
				registry.Executors,
				executor,
				capability.Members,
				capability.Metadata,
				contract,
				capability.WorkerKeyBinding,
			},
			description: ExecutorDeclarationDescription{
				Qualifier:            s.layout.description.Keyspace.Qualifier,
				Namespace:            s.layout.description.Keyspace.Namespace,
				Identity:             identity.state.description,
				DefinitionName:       d.Name,
				WorkerName:           d.WorkerName,
				WorkerKey:            d.WorkerKey,
				ContractRevision:     d.ContractRevision,
				SchemaID:             d.SchemaID,
				WireCodecs:           d.WireCodecs,
				Runtime:              "go",
				ImplementationDigest: implementation,
				CapabilityDigest:     canonical,
				CanonicalDigest:      canonical,
				FanoutCapable:        d.Trigger == TriggerFanoutOnly,
				Capacity:             config.ExecutorCapacity,
				ExpireMillis:         config.ExecutorExpireMillis,
			},
		},
	}, nil
}

// executorMetadataDigest 业务作用：对受控冻结声明形成完整原Worker摘要，保留单个复合文本的协议长度前缀。
// 参数说明：
// - text：来自有界身份与定义字段的已拼接材料，仅内部调用，不按普通名称规则截断Schema。
// 返回：完整64位小写hex摘要；只供登记比较或观测，不替代原始Worker和合同字段复验。
func executorMetadataDigest(text string) string {
	digest := framedJobDigest(text)
	return hex.EncodeToString(digest[:])
}

// Description 业务作用：显式交付冻结登记合同的值描述，调用方修改观察结果不能改变原来源或注销坐标。
// 参数说明: 无。
// 返回：原身份、合同、角色与运行预算；空声明固定拒绝，不读取Redis或证明能力已登记。
func (d *ExecutorDeclaration) Description() (ExecutorDeclarationDescription, error) {
	if d == nil || d.state == nil {
		return ExecutorDeclarationDescription{}, ErrExecutorDeclaration
	}
	return d.state.description, nil
}

// String 业务作用：默认格式化不自动展开节点、Worker或Schema材料。
// 参数说明: 无。
// 返回：固定声明类别摘要。
func (d ExecutorDeclaration) String() string {
	return "job.ExecutorDeclaration"
}

// GoString 业务作用：详细格式化仍保持登记材料与来源绑定私有。
// 参数说明: 无。
// 返回：固定摘要，合同字段须显式读取Description。
func (d ExecutorDeclaration) GoString() string {
	return d.String()
}

// LogValue 业务作用：结构日志不隐式输出执行器登记材料或原始键。
// 参数说明: 无。
// 返回：固定字符串属性，不执行登记或续期。
func (d ExecutorDeclaration) LogValue() slog.Value {
	return slog.StringValue(d.String())
}
