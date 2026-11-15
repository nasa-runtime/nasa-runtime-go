package job

import (
	"errors"
	"log/slog"
	"strings"
)

var ErrExecutorIdentity = errors.New("nadis/job: executor identity declaration rejected")

type ExecutorIdentity struct {
	state *executorIdentityState
}

type ExecutorIdentityDescription struct {
	ApplicationName  string
	InstanceIdentity string
	NodeIdentity     string
	ExecutorID       string
	StartupID        string
}

type executorIdentityState struct {
	description ExecutorIdentityDescription
}

// NewExecutorIdentity 业务作用：冻结稳定节点与本次启动的两层身份，避免不同组成字段拼接成相同执行器记录。
// 参数说明：
// - applicationName：跨启动稳定的应用名，按共同ASCII名称规则去除首尾空白，禁止冒号。
// - instanceIdentity：应用内跨启动稳定且唯一的实例名，使用相同有界规则，禁止冒号。
// - startupID：调用方为本次进程启动提供的唯一名称，禁止冒号；重启时不得复用旧值。
// 返回：不可变身份，node为application:instance、executor为node:startup；任一字段非法整体拒绝。不读取主机或环境、不生成启动标识、不登记能力或取得执行权。
func NewExecutorIdentity(applicationName, instanceIdentity, startupID string) (*ExecutorIdentity, error) {
	values := [3]string{
		applicationName,
		instanceIdentity,
		startupID,
	}
	for index, value := range values {
		name, err := NormalizeName(value)
		// 冒号专用于层级边界，不能让不同应用、实例或启动组合共享同一个持久身份。
		if err != nil || strings.ContainsRune(name, ':') {
			return nil, ErrExecutorIdentity
		}
		values[index] = name
	}
	node := values[0] + ":" + values[1]
	return &ExecutorIdentity{
		state: &executorIdentityState{
			description: ExecutorIdentityDescription{
				ApplicationName:  values[0],
				InstanceIdentity: values[1],
				NodeIdentity:     node,
				ExecutorID:       node + ":" + values[2],
				StartupID:        values[2],
			},
		},
	}, nil
}

// Description 业务作用：显式交付冻结身份，供注册表键和跨启动节点寻址使用。
// 参数说明: 无。
// 返回：独立值描述；空身份拒绝，不证明调用方提供的实例或启动标识在外部系统唯一。
func (i *ExecutorIdentity) Description() (ExecutorIdentityDescription, error) {
	if i == nil || i.state == nil {
		return ExecutorIdentityDescription{}, ErrExecutorIdentity
	}
	return i.state.description, nil
}

// String 业务作用：默认格式化不自动输出应用、节点或启动身份。
// 参数说明: 无。
// 返回：固定身份类别摘要。
func (i ExecutorIdentity) String() string {
	return "job.ExecutorIdentity"
}

// GoString 业务作用：详细格式化仍保持执行器身份材料私有。
// 参数说明: 无。
// 返回：固定摘要，需要身份字段时必须显式读取Description。
func (i ExecutorIdentity) GoString() string {
	return i.String()
}

// LogValue 业务作用：结构日志不隐式展开节点或启动标识。
// 参数说明: 无。
// 返回：固定字符串属性，不参与登记或续期。
func (i ExecutorIdentity) LogValue() slog.Value {
	return slog.StringValue(i.String())
}
