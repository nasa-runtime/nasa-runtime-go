package naml

import (
	"context"
	"reflect"

	"nasa/nalog"
)

// MaxBindingTagBytes 限制单个导出目标字段的完整结构标签字节，避免无界扫描类型元数据。
const MaxBindingTagBytes = 16 << 10

// BindOptions 固定输入结构、目标构造和未知字段策略，零值使用有限默认预算。
type BindOptions struct {
	// AllowLiteralKeys 显式允许输入原键及naml标签中的点或方括号，不展开为深层字段。
	AllowLiteralKeys bool
	// Limits 约束完整输入复制，不求值表达式；整体零值使用默认预算。
	Limits Limits
	// Values 限制目标访问次数，包含指针与动态接口包装，默认100000。
	Values int
	// StorageBytes 限制目标类型的累计逻辑存储字节，默认32MiB；不代表 RSS。
	StorageBytes int
	// Fields 限制结构体字段描述访问次数，包含未导出或忽略字段，默认100000。
	Fields int
	// AllowUnknownFields 允许忽略映射中目标结构体未声明的字段，默认拒绝。
	AllowUnknownFields bool
}

// BindReport 描述一次成功绑定的输入及目标工作量，不含配置材料。
type BindReport struct {
	InputNodes   int
	Values       int
	StorageBytes int
	Fields       int
}

// Binder 可并发向不同目标构造独立配置，不执行自定义反序列化方法，不拥有资源发布权。
type Binder struct {
	options BindOptions
	id      uint64
	faults  [len(configErrorKinds) + 3]nalog.EventGate
}

var bindingFault nalog.EventGate

// NewBinder 业务作用：在接触配置前冻结输入和目标构造预算。
// 参数说明：
// - options：宿主固定的结构、存储、字面键与未知字段策略；零值额度使用默认，负值拒绝。
// 返回：可复用绑定器；非法额度返回 Invalid，不读取配置或调用目标方法。
func NewBinder(options BindOptions) (*Binder, error) {
	valid := prepareLimits(&options.Limits) && options.Values >= 0 && options.StorageBytes >= 0 && options.Fields >= 0
	if !valid {
		if decision := bindingFault.Failure(); decision.Emit {
			configLogger.Error("configuration binder rejected", "operation", "binder_config", "reason", "invalid_limits", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return nil, &ConfigError{kind: Invalid}
	}
	if options.Values == 0 {
		options.Values = 100000
	}
	if options.StorageBytes == 0 {
		options.StorageBytes = 32 << 20
	}
	if options.Fields == 0 {
		options.Fields = 100000
	}
	binder := &Binder{
		options: options,
		id:      configSequence.Add(1),
	}
	if decision := bindingFault.Recovery(); decision.Emit {
		configLogger.Info("configuration binder observed valid", "owner_id", binder.id, "operation", "binder_config", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	configLogger.Info("configuration binder prepared", "owner_id", binder.id, "operation", "binder_prepare")
	return binder, nil
}

// Bind 业务作用：按目标类型在私有候选中受检绑定，整份成功后才替换宿主目标。
// 参数说明：
// - ctx：复制与逐值构造边界的取消和期限，不启动后台工作。
// - value：已完成求值的标量或内存树，调用期间不得并发修改；本入口不解释占位符。
// - target：非 nil 指针，其指向的变量在本次调用结束前须由宿主独占。
// 返回：成功时替换目标并给出计数；失败保留原目标且报告为零，错误不含原值或目标类型名。
func (b *Binder) Bind(ctx context.Context, value any, target any) (report BindReport, err error) {
	if b == nil {
		return BindReport{}, &ConfigError{kind: Invalid}
	}
	completed := false
	defer func() {
		b.observe(report, err, completed)
	}()
	if ctx == nil {
		return BindReport{}, &ConfigError{kind: Invalid}
	}
	destination := reflect.ValueOf(target)
	if !destination.IsValid() || destination.Kind() != reflect.Pointer || destination.IsNil() {
		return BindReport{}, &ConfigError{kind: Invalid}
	}
	state := &bindingState{
		ctx:     ctx,
		options: b.options,
	}
	// 先约束根类型大小再分配，不能用巨大静态数组或结构体绕过输入节点预算。
	if err := state.storage(destination.Type().Elem().Size(), 1, ""); err != nil {
		return BindReport{}, err
	}
	input := &evaluator{
		ctx: ctx,
		resolver: &Resolver{
			options: Options{
				Limits:           b.options.Limits,
				AllowLiteralKeys: b.options.AllowLiteralKeys,
			},
		},
		nodes: make(map[string]any),
	}
	frozen, err := input.freeze(value, "", 0)
	if err != nil {
		return BindReport{}, err
	}
	state.report.InputNodes = input.report.Nodes
	candidate := reflect.New(destination.Type().Elem()).Elem()
	if err := state.assign(frozen, candidate, "", 0); err != nil {
		return BindReport{}, err
	}
	// 全部字段和最后取消门禁通过后才替换目标，失败不会留下半绑定配置。
	if err := ctx.Err(); err != nil {
		return BindReport{}, err
	}
	destination.Elem().Set(candidate)
	completed = true
	return state.report, nil
}

// observe 业务作用：以固定来源观察绑定拒绝、恢复和真实完成，不记录目标或原值。
// 参数说明：
// - report：成功绑定的规模；失败为零。
// - err：当前返回的脱敏错误或取消。
// - completed：目标是否已完整赋值，区分异常退出与正常成功。
// 返回：同步完成日志责任；不持共享配置锁，不把绑定视为运行态发布。
func (b *Binder) observe(report BindReport, err error, completed bool) {
	if completed {
		for index := range b.faults {
			if decision := b.faults[index].Recovery(); decision.Emit {
				configLogger.Info("configuration binding observed valid", "owner_id", b.id, "operation", "bind_recovered", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
		configLogger.Info("configuration bound", "owner_id", b.id, "operation", "bind_complete", "input_nodes", report.InputNodes, "values", report.Values, "storage_bytes", report.StorageBytes, "fields", report.Fields)
		return
	}
	index, reason, level := classifyFailure(err)
	if err == nil {
		index, reason = len(configErrorKinds)+2, "abnormal_exit"
	}
	if decision := b.faults[index].Failure(); decision.Emit {
		configLogger.Log(context.Background(), level, "configuration binding rejected", "owner_id", b.id, "operation", "bind_reject", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

type bindingState struct {
	ctx     context.Context
	options BindOptions
	report  BindReport
}

// storage 业务作用：在反射分配前预留类型存储量，采用除法门禁避免乘法溢出。
// 参数说明：
// - size：单个类型的反射大小，不包含其间接存储。
// - count：将分配的元素数量。
// - path：当前配置字段，仅供显式错误定位。
// 返回：额度足够时累计计数；超限返回 Limit，不执行相应分配。
func (s *bindingState) storage(size uintptr, count int, path string) error {
	remaining := s.options.StorageBytes - s.report.StorageBytes
	if count < 0 || count > 0 && (size > uintptr(remaining) || size > 0 && uintptr(count) > uintptr(remaining)/size) {
		return &ConfigError{
			kind: Limit,
			path: path,
		}
	}
	s.report.StorageBytes += int(size * uintptr(count))
	return nil
}
