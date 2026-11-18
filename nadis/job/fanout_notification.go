package job

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
)

const MaxFanoutNotificationBytes = 128
const MaxFanoutNotificationMaterialBytes = 16 * 1024

var ErrFanoutNotification = errors.New("nadis/job: fanout notification locator rejected")

type FanoutNotificationDescription struct {
	Receiver        ExecutorDeclarationDescription
	Bucket          uint32
	PubSubMode      PubSubMode
	FanoutID        string
	Seq             int64
	AssignmentEpoch int64
	MessageID       string
	ShardRunID      string
	ExecutionKey    string
	Envelope        string
	Keys            [6]string
	IntentDigest    string
}

type FanoutNotification struct {
	state *fanoutNotificationState
}

type fanoutNotificationState struct {
	keyspace    *keyspaceState
	config      RuntimeConfig
	receiver    *executorDeclarationState
	description FanoutNotificationDescription
}

// ParseFanoutNotification 业务作用：按原私有来源和本地目标节点冻结有界通知定位，不把Pub/Sub信封解释为接收或执行权。
// 参数说明：
// - receiver：同私有Keyspace与完整运行配置的FanoutCapable声明，只提供本地节点及Worker合同期望。
// - channel：收到通知的完整原频道，必须匹配FID稳定桶与receiver节点，不裁剪或重定向。
// - envelope：最多128字节的FID、seq、assignmentEpoch、messageID四字段原字节，调用期间不得并发改写输入或wrapper。
// 返回：最多16KiB材料的不可变纯内存定位；来源、角色、频道或规范字段不成立拒绝。不占Source、读时钟、访问Redis、订阅、创建组、确认PEL、接收或执行业务；当前持久权威须另行复验。
func (p *RuntimeProfile) ParseFanoutNotification(receiver *ExecutorDeclaration, channel string, envelope []byte) (*FanoutNotification, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if receiver == nil || receiver.state == nil || receiver.state.identity == nil ||
		receiver.state.keyspace != s.layout.keyspace || receiver.state.config != s.description.Config ||
		!receiver.state.description.FanoutCapable || len(envelope) == 0 || len(envelope) > MaxFanoutNotificationBytes {
		return nil, ErrFanoutNotification
	}
	r := receiver.state
	text := string(envelope)
	fields := strings.Split(text, "|")
	if len(fields) != 4 || !canonicalRunID(fields[0]) || fields[1] == "" || fields[2] == "" || !manualFireStreamID(fields[3]) {
		return nil, ErrFanoutNotification
	}
	seq, seqErr := runRecordInteger(fields[1])
	epoch, epochErr := runRecordInteger(fields[2])
	if seqErr != nil || epochErr != nil || seq < 0 || seq >= MaxSnapshotMembers || epoch < 0 {
		return nil, ErrFanoutNotification
	}
	k := &Keyspace{state: s.layout.keyspace}
	bucket, err := k.FanoutBucket(fields[0])
	if err != nil {
		return nil, ErrFanoutNotification
	}
	notify, err := k.FanoutNotifyChannel(bucket, r.identity.description.NodeIdentity)
	// 频道属于本私有来源与稳定节点，跨桶、跨节点或回执频道不能借相同四字段成为本地通知。
	if err != nil || channel != notify {
		return nil, ErrFanoutNotification
	}
	root, err := k.FanoutRoot(fields[0])
	if err != nil {
		return nil, ErrFanoutNotification
	}
	shard, err := k.FanoutShard(fields[0], seq)
	if err != nil {
		return nil, ErrFanoutNotification
	}
	indices, err := k.Fanout(bucket)
	if err != nil {
		return nil, ErrFanoutNotification
	}
	inbox, err := k.FanoutInbox(fields[0], r.identity.description.NodeIdentity)
	if err != nil {
		return nil, ErrFanoutNotification
	}
	run, err := ShardRunID(fields[0], seq)
	if err != nil {
		return nil, ErrFanoutNotification
	}
	execution, err := k.ExecutionKey(fields[0], seq)
	if err != nil {
		return nil, ErrFanoutNotification
	}
	description := FanoutNotificationDescription{
		Receiver:        r.description,
		Bucket:          bucket,
		PubSubMode:      s.layout.description.PubSubMode,
		FanoutID:        fields[0],
		Seq:             seq,
		AssignmentEpoch: epoch,
		MessageID:       fields[3],
		ShardRunID:      run,
		ExecutionKey:    execution,
		Envelope:        text,
		Keys:            [6]string{root, shard, indices.Receipts, indices.Ready, inbox, notify},
	}
	material, err := json.Marshal(struct {
		Config       RuntimeConfig
		Notification FanoutNotificationDescription
	}{
		Config:       s.description.Config,
		Notification: description,
	})
	if err != nil || len(material) > MaxFanoutNotificationMaterialBytes {
		return nil, ErrFanoutNotification
	}
	digest := framedJobDigest("fanout_notification_locator", s.layout.description.Fingerprint, string(material))
	description.IntentDigest = hex.EncodeToString(digest[:])
	return &FanoutNotification{state: &fanoutNotificationState{
		keyspace:    s.layout.keyspace,
		config:      s.description.Config,
		receiver:    r,
		description: description,
	}}, nil
}

// Description 业务作用：显式交付通知定位和本地合同期望的完整值副本，不把历史信号变成当前持久确认。
// 参数说明: 无。
// 返回：独立描述和六键数组，空句柄拒绝；键依次为root、shard、receipts、ready、inbox、notify。当前目标、消息、Worker合同及assignment仍须读取和原子复验。
func (n *FanoutNotification) Description() (FanoutNotificationDescription, error) {
	if n == nil || n.state == nil {
		return FanoutNotificationDescription{}, ErrFanoutNotification
	}
	return n.state.description, nil
}

// String 业务作用：默认格式化保持通知身份、目标节点与消息坐标私有。
// 参数说明: 无。
// 返回：固定定位类别，不发出接收或执行动作。
func (n FanoutNotification) String() string {
	return "job.FanoutNotification"
}

// GoString 业务作用：详细格式化不展开原信封、本地合同或路由。
// 参数说明: 无。
// 返回：固定定位类别。
func (n FanoutNotification) GoString() string {
	return n.String()
}

// LogValue 业务作用：结构日志不自动记录原消息、目标或Worker合同材料。
// 参数说明: 无。
// 返回：固定字符串属性，不证明收到或执行了持久分片。
func (n FanoutNotification) LogValue() slog.Value {
	return slog.StringValue(n.String())
}
