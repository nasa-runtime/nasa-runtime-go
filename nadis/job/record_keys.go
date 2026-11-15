package job

import "strconv"

type JobRecordKeys struct {
	Definition string
	WaitQueue  string
}

type CapabilityKeys struct {
	Members          string
	Metadata         string
	WorkerKeyBinding string
}

// Job 业务作用：在原已选择分片定位任务定义与串行等待队列，不因重新计算哈希而把既有记录搬到另一分片。
// 参数说明：
// - shard：原持久分片下标，入口只核对布局范围，不推断当前任务是否已注册。
// - jobName：已经规范的原任务名，不隐式裁剪或改变大小写。
// 返回：完整定义及等待队列键组；非法输入不返回部分地址，不读写记录或取得调度权。
func (k *Keyspace) Job(shard uint32, jobName string) (JobRecordKeys, error) {
	prefix, err := k.shardPrefix(shard)
	if err != nil {
		return JobRecordKeys{}, err
	}
	if !canonicalName(jobName) {
		return JobRecordKeys{}, ErrName
	}
	return JobRecordKeys{
		Definition: prefix + "job:" + jobName,
		WaitQueue:  prefix + "waitq:" + jobName,
	}, nil
}

// Run 业务作用：在原调度分片定位普通Run持久记录，保持运行身份与索引操作处于同一原子边界。
// 参数说明：
// - shard：原已选择的分片，必须在冻结布局内。
// - runID：32字符小写hex身份，只核对格式，不证明记录存在或归属。
// 返回：原run记录键；非法输入拒绝，不创建Run或重建执行资格。
func (k *Keyspace) Run(shard uint32, runID string) (string, error) {
	prefix, err := k.shardPrefix(shard)
	if err != nil {
		return "", err
	}
	if !canonicalRunID(runID) {
		return "", ErrIdentifier
	}
	return prefix + "run:" + runID, nil
}

// Dispatch 业务作用：以完整共享Worker摘要定位原分片派发流，避免截断或直接拼能力名导致不同实现读取不同通道。
// 参数说明：
// - shard：已选择的原调度分片。
// - workerName：规范能力名，按原WorkerKey合同派生完整摘要。
// 返回：同原分片slot的派发Stream键；非法来源、分片或名称拒绝，不写消息或登记消费者。
func (k *Keyspace) Dispatch(shard uint32, workerName string) (string, error) {
	prefix, err := k.shardPrefix(shard)
	if err != nil {
		return "", err
	}
	digest, err := WorkerKey(workerName)
	if err != nil {
		return "", err
	}
	return prefix + "dispatch:" + digest, nil
}

// Executor 业务作用：定位原registry中的完整执行器复合身份，不以基础名称上限截断启动代次。
// 参数说明：
// - executorID：已冻结的ASCII身份，最多MaxExecutorIdentityBytes，不在此拆分或认证组成部分。
// 返回：原执行器HASH键；非法输入拒绝，不登记、续租或覆盖执行器。
func (k *Keyspace) Executor(executorID string) (string, error) {
	prefix, err := k.registryPrefix()
	if err != nil {
		return "", err
	}
	if !canonicalNameWithin(executorID, MaxExecutorIdentityBytes) {
		return "", ErrName
	}
	return prefix + "executor:" + executorID, nil
}

// Capability 业务作用：同时定位原Worker能力成员、元数据及完整摘要绑定，保持能力名和派发路由的关联边界。
// 参数说明：
// - workerName：原规范Worker能力名。
// 返回：同registry slot的完整键组；非法名称无部分结果，不验证已有契约或发布能力。
func (k *Keyspace) Capability(workerName string) (CapabilityKeys, error) {
	prefix, err := k.registryPrefix()
	if err != nil {
		return CapabilityKeys{}, err
	}
	digest, err := WorkerKey(workerName)
	if err != nil {
		return CapabilityKeys{}, err
	}
	return CapabilityKeys{
		Members:          prefix + "capability:" + workerName,
		Metadata:         prefix + "capability-meta:" + workerName,
		WorkerKeyBinding: prefix + "worker-key:" + digest,
	}, nil
}

// Contract 业务作用：定位Worker明确修订号的共享契约，不把未知或无效修订映射到默认契约。
// 参数说明：
// - workerName：原规范能力名。
// - revision：正int64契约修订，完整十进制参与地址，持久整数预算仍由运行协议核对。
// 返回：原registry契约键；名称或修订非法拒绝，不发布、迁移或选择契约。
func (k *Keyspace) Contract(workerName string, revision int64) (string, error) {
	prefix, err := k.registryPrefix()
	if err != nil {
		return "", err
	}
	if !canonicalName(workerName) {
		return "", ErrName
	}
	if revision <= 0 {
		return "", ErrIdentifier
	}
	return prefix + "contract:" + workerName + ":" + strconv.FormatInt(revision, 10), nil
}

// FanoutEvidence 业务作用：定位稳定节点的原Fanout失联证据记录，不把键的存在或可派生性当作真实缺席证据。
// 参数说明：
// - nodeIdentity：已冻结ASCII节点身份，最多MaxNodeIdentityBytes，保留完整应用与实例组合。
// 返回：registry slot内的证据键；非法输入拒绝，不记录失联或重新分配分片。
func (k *Keyspace) FanoutEvidence(nodeIdentity string) (string, error) {
	prefix, err := k.registryPrefix()
	if err != nil {
		return "", err
	}
	if !canonicalNameWithin(nodeIdentity, MaxNodeIdentityBytes) {
		return "", ErrName
	}
	return prefix + "fanout-evidence:" + nodeIdentity, nil
}

// FanoutRoot 业务作用：按原批次身份的稳定桶定位Fanout根记录，保持恢复或重发指向同一批次。
// 参数说明：
// - fanoutID：原32字符小写hex批次身份。
// 返回：原root键；非法来源或身份拒绝，不建立intent或接管批次。
func (k *Keyspace) FanoutRoot(fanoutID string) (string, error) {
	prefix, err := k.fanoutRecordPrefix(fanoutID)
	if err != nil {
		return "", err
	}
	return prefix + "root:" + fanoutID, nil
}

// FanoutShard 业务作用：定位批次内稳定序号的分片记录，不随分片执行attempt或目标重新分配改换同一批次记录地址。
// 参数说明：
// - fanoutID：原32字符小写hex批次身份。
// - seq：非负完整int64序号，当前分片总数与持久范围仍须另行核对。
// 返回：与原批次root同slot的记录键；非法输入拒绝，不授予assignment或写权。
func (k *Keyspace) FanoutShard(fanoutID string, seq int64) (string, error) {
	prefix, err := k.fanoutRecordPrefix(fanoutID)
	if err != nil {
		return "", err
	}
	if seq < 0 {
		return "", ErrIdentifier
	}
	return prefix + "shard:" + fanoutID + ":" + strconv.FormatInt(seq, 10), nil
}

// FanoutInbox 业务作用：在原批次桶内定位稳定目标节点的接收流，使多个批次共享同一节点投递入口。
// 参数说明：
// - fanoutID：用于选择稳定桶的原批次身份，不作为inbox后缀。
// - nodeIdentity：最多MaxNodeIdentityBytes的完整规范节点身份。
// 返回：原桶内的inbox Stream键；非法输入拒绝，不发送、确认或重放投递。
func (k *Keyspace) FanoutInbox(fanoutID, nodeIdentity string) (string, error) {
	prefix, err := k.fanoutRecordPrefix(fanoutID)
	if err != nil {
		return "", err
	}
	if !canonicalNameWithin(nodeIdentity, MaxNodeIdentityBytes) {
		return "", ErrName
	}
	return prefix + "inbox:" + nodeIdentity, nil
}

// FanoutNotifyChannel 业务作用：按原固定桶定位稳定节点通知频道，供批次开始前显式准备订阅。
// 参数说明：
// - bucket：冻结布局内的原Fanout桶下标。
// - nodeIdentity：最多MaxNodeIdentityBytes的完整规范节点身份。
// 返回：原桶同slot通知频道；非法输入拒绝，不订阅、发布或证明投递完成。
func (k *Keyspace) FanoutNotifyChannel(bucket uint32, nodeIdentity string) (string, error) {
	prefix, err := k.fanoutPrefix(bucket)
	if err != nil {
		return "", err
	}
	if !canonicalNameWithin(nodeIdentity, MaxNodeIdentityBytes) {
		return "", ErrName
	}
	return prefix + "notify:" + nodeIdentity, nil
}

// FanoutReceiptChannel 业务作用：按原固定桶定位发起执行器回执频道，保持启动代次完整而不把通知当成持久回执。
// 参数说明：
// - bucket：冻结布局内的原Fanout桶下标。
// - executorID：最多MaxExecutorIdentityBytes的完整规范执行器身份。
// 返回：原桶同slot回执频道；非法输入拒绝，不发布回执或取得完成权。
func (k *Keyspace) FanoutReceiptChannel(bucket uint32, executorID string) (string, error) {
	prefix, err := k.fanoutPrefix(bucket)
	if err != nil {
		return "", err
	}
	if !canonicalNameWithin(executorID, MaxExecutorIdentityBytes) {
		return "", ErrName
	}
	return prefix + "receipt:" + executorID, nil
}

// fanoutRecordPrefix 业务作用：在原来源和严格批次身份成立后选择稳定桶，记录入口不能用非规范身份改变路由。
// 参数说明：
// - fanoutID：待定位的原32字符小写hex批次身份。
// 返回：已核对的原桶前缀；空来源或非法身份拒绝，不落入隐含默认桶。
func (k *Keyspace) fanoutRecordPrefix(fanoutID string) (string, error) {
	state, err := k.layout()
	if err != nil {
		return "", err
	}
	if !canonicalRunID(fanoutID) {
		return "", ErrIdentifier
	}
	bucket := stablePartition(fanoutID, state.config.FanoutBucketCount)
	return "rjob:{" + state.scope + ":fanout:" + layoutIndex(bucket) + "}:", nil
}
