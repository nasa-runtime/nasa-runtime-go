package httpclient

import (
	"errors"
	"strings"
)

const MaxClients = 256

var (
	ErrClientSet     = errors.New("nabase/httpclient: client set rejected")
	ErrUnknownClient = errors.New("nabase/httpclient: unknown named client")
	ErrDefaultClient = errors.New("nabase/httpclient: default client unavailable")
)

type ClientSet struct {
	state *clientSetState
}

type clientSetState struct {
	clients       map[string]*Client
	defaultClient *Client
}

// NewClientSet 业务作用：冻结场景或qualifier到共享客户端的绑定，防止未知名称或缺省选择把请求发到另一业务环境。
// 参数说明：
// - clients：最多256个显式命名的既有客户端，名称为1..64字节ASCII字母数字、下划线或连字符且首字符为字母数字。
// - defaultName：宿主显式默认引用；空值仅选择名为primary的客户端，不猜选唯一条目。
// 返回：保留每个客户端原状态和借用门禁的不可变集合；非法、空句柄或未知显式默认引用拒绝。
func NewClientSet(clients map[string]*Client, defaultName string) (*ClientSet, error) {
	if len(clients) > MaxClients {
		return nil, ErrClientSet
	}
	result := &clientSetState{clients: make(map[string]*Client, len(clients))}
	for name, client := range clients {
		if !validClientName(name) || client == nil || client.state == nil {
			return nil, ErrClientSet
		}
		// 确切复制原句柄，后续场景选择不能把受限借用恢复为具有关闭权的客户端。
		frozen := *client
		result.clients[strings.Clone(name)] = &frozen
	}
	if defaultName != "" {
		if !validClientName(defaultName) || result.clients[defaultName] == nil {
			return nil, ErrClientSet
		}
		result.defaultClient = result.clients[defaultName]
	} else {
		result.defaultClient = result.clients["primary"]
	}
	return &ClientSet{state: result}, nil
}

// Client 业务作用：按明确场景选择调用能力，未知名称不回退到primary、全局客户端或其它发现环境。
// 参数说明：
// - name：空值选择构造时的默认引用，其它值必须精确命中原集合。
// 返回：共享原私有状态和准入的独立句柄；空集合、缺默认或未知场景拒绝。
func (s *ClientSet) Client(name string) (*Client, error) {
	if s == nil || s.state == nil {
		return nil, ErrClientSet
	}
	client := s.state.defaultClient
	if name != "" {
		if !validClientName(name) {
			return nil, ErrUnknownClient
		}
		client = s.state.clients[name]
		if client == nil {
			return nil, ErrUnknownClient
		}
	} else if client == nil {
		return nil, ErrDefaultClient
	}
	frozen := *client
	return &frozen, nil
}

// validClientName 业务作用：为场景目录限定有限且无歧义的连接身份，避免任意目标URL变成资源缓存键。
// 参数说明：
// - name：按原大小写精确使用的具名客户端身份。
// 返回：符合共同qualifier输入域时为真，不访问集合或创建默认项。
func validClientName(name string) bool {
	if name == "" || len(name) > 64 {
		return false
	}
	for index := 0; index < len(name); index++ {
		value := name[index]
		alpha := value >= 'a' && value <= 'z' || value >= 'A' && value <= 'Z' || value >= '0' && value <= '9'
		if !alpha && (index == 0 || value != '_' && value != '-') {
			return false
		}
	}
	return true
}
