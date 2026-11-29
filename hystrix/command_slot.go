package hystrix

import (
	"strings"
	"time"
)

// CommandSlot 保存代码声明，不在静态作用域保留受管运行时或命令。
type CommandSlot struct {
	state *commandSlotState
}

type commandSlotState struct {
	options    Options
	identity   managedCommandIdentity
	hasManaged bool
	standalone *Command
}

// NewCommandSlot 业务作用：冻结稳定业务命令及执行额度，便于在宿主启动时整体装配。
// 参数说明：
// - options：命令名称、分组、执行额度和固定 HTTP 终态行为。
// 返回：纯声明。参数越界时拒绝，不注册命令或启动任务。
func NewCommandSlot(options Options) (*CommandSlot, error) {
	identity, err := fixedCommandIdentity(&options)
	if err != nil {
		return nil, err
	}
	return &CommandSlot{state: &commandSlotState{
		options:  options,
		identity: identity,
	}}, nil
}

// fixedCommandIdentity 业务作用：以当前目录允许的容量、组和名称冻结命令的精确身份。
// 参数说明：
// - options：当前候选副本；空组使用 Go 默认分组。
// 返回：可用的固定身份或配置错误，业务能力在通过原目录门禁后才登记。
func fixedCommandIdentity(options *Options) (managedCommandIdentity, error) {
	if options.Group == "" {
		options.Group = "default"
	}
	if options.Name == "" || len(options.Name) > 128 || strings.TrimSpace(options.Name) != options.Name ||
		len(options.Group) > 128 || strings.TrimSpace(options.Group) != options.Group ||
		options.MaxConcurrent < 0 || options.MaxConcurrent > 65_536 ||
		options.Timeout < 0 || options.Timeout > time.Hour {
		return managedCommandIdentity{}, ErrManagedConfiguration
	}
	return managedCommandIdentity{
		name:  options.Name,
		group: options.Group,
	}, nil
}

// prepareSlots 业务作用：在发布运行时前完成代码槽的唯一性检查和纯内存装配。
// 参数说明：
// - inputs：启动计划声明的代码槽及固定顺序。
// 返回：全部初始命令或拒绝。启动失败不会修改任何静态槽的既有归属。
func (s *managedRuntimeState) prepareSlots(inputs []*CommandSlot) ([]*Command, error) {
	commands := make([]*Command, 0, len(inputs))
	for _, input := range inputs {
		if input == nil || input.state == nil {
			return nil, ErrManagedConfiguration
		}
		slot := input.state
		if _, exists := s.commands[slot.identity]; exists {
			return nil, ErrManagedDirectory
		}
		command := allocateCommand(slot.options)
		command.managed = s
		s.commands[slot.identity] = command
		s.slots[slot] = command
		commands = append(commands, command)
	}
	return commands, nil
}

// Get 业务作用：按实际运行代次取得代码声明对应的唯一命令。
// 参数说明: 无。
// 返回：本代命令，首次未预装配时在同一目录内创建。原受管槽在无代可用时拒绝降级成独立命令。
func (slot *CommandSlot) Get() (*Command, error) {
	if slot == nil || slot.state == nil {
		return nil, ErrManagedConfiguration
	}
	command, activity, created, err := slot.resolve()
	if err != nil {
		return nil, err
	}
	defer activity.release()
	if created {
		command.observeCreated()
	}
	return command, nil
}

// resolve 业务作用：在目录发布、关闭和独立构造共用的门禁内选择同一代码槽的原命令。
// 参数说明: 无。
// 返回：当前命令、构造责任及是否首次登记；失权或目录不能接纳时不交付。
func (slot *CommandSlot) resolve() (*Command, *managedActivity, bool, error) {
	registryMu.Lock()
	defer registryMu.Unlock()
	data := slot.state
	if owner := managedCommandOwner; owner != nil {
		if command := owner.slots[data]; command != nil {
			activity, err := owner.admit()
			if err != nil {
				return nil, nil, false, err
			}
			return command, activity, false, nil
		}
		command, activity, err := owner.register(data.options)
		if err != nil {
			return nil, nil, false, err
		}
		// 受管命令只放在本代目录；静态槽仅记是否曾承担受管责任。
		owner.slots[data] = command
		data.hasManaged = true
		return command, activity, true, nil
	}
	if data.hasManaged {
		// 旧应用退役后不得用其代码槽默默创建没有应用门禁的独立命令。
		return nil, nil, false, ErrManagedClosed
	}
	if data.standalone != nil {
		return data.standalone, nil, false, nil
	}
	command := allocateCommand(data.options)
	data.standalone = command
	registry = append(registry, command)
	command.startCostTimeLogger()
	return command, nil, true, nil
}
