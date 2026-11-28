package napp

import (
	"context"
	"crypto/sha256"
	"sort"
	"unicode/utf8"

	"nasa/naml"
)

type socketClientsReloadGuard struct {
	declaration any
	exists      bool
	materials   []socketClientCredential
}

type socketClientCredential struct {
	id     string
	digest [sha256.Size]byte
}

// freezeSocketClientsReload 业务作用：固定启动时的整段出站定义和实际使用凭据的本地比较证据，不延长原材料的所有权。
// 参数说明：
// - ctx：复制启动段、计算凭据摘要与最终交付的共同期限。
// - plan：原启动快照已经校验的出站定义与同代材料权限。
// 返回：独立的比较门禁；本代材料不可读、缺失或非法时拒绝，完成后不保留原凭据副本。
func freezeSocketClientsReload(ctx context.Context, plan *SocketClientsPlan) (*socketClientsReloadGuard, error) {
	if plan.snapshot == nil {
		return nil, ErrSocketClientPlan
	}
	node, exists, err := plan.snapshot.Lookup(ctx, socketClientsConfigPath)
	if err != nil {
		return nil, err
	}
	guard := &socketClientsReloadGuard{
		declaration: node,
		exists:      exists,
	}
	for _, id := range plan.SecretIDs() {
		digest, found, err := socketClientCredentialDigest(ctx, plan.snapshot, id)
		if err != nil {
			return nil, err
		}
		if !found {
			// 缺失凭据不能成为允许后续与匿名连接比较的启动基线。
			return nil, ErrSocketClientSecret
		}
		guard.materials = append(guard.materials, socketClientCredential{
			id:     id,
			digest: digest,
		})
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return guard, nil
}

// checkSecretDeclarations 业务作用：拒绝候选移除出站连接仍在使用的材料声明，避免将已撤回的用途发布到原应用。
// 参数说明：
// - ctx：逐项比较声明的共同期限。
// - declarations：当前候选完整验证、按身份排序的材料声明。
// 返回：任一活动身份缺失时要求重启；拒绝发生在尝试读取候选材料前。
func (g *socketClientsReloadGuard) checkSecretDeclarations(ctx context.Context, declarations *SecretDeclarations) error {
	for _, original := range g.materials {
		if err := ctx.Err(); err != nil {
			return err
		}
		index := sort.Search(len(declarations.specs), func(i int) bool {
			return declarations.specs[i].options.ID >= original.id
		})
		if index == len(declarations.specs) || declarations.specs[index].options.ID != original.id {
			return ErrConfigReloadRestartRequired
		}
	}
	return nil
}

// checkDeclaration 业务作用：在候选可以读取外部材料前复验整段固定配置，禁止晚到定义扩大同一个运行 owner。
// 参数说明：
// - ctx：节点复制与结构比较共用的取消。
// - candidate：当前来源已经验证结构的完整配置树。
// 返回：定义、存在性或类型改变时整帧要求重启；无变化时仍须复验实际凭据。
func (g *socketClientsReloadGuard) checkDeclaration(ctx context.Context, candidate *naml.Resolution) error {
	node, exists, err := candidate.Lookup(ctx, socketClientsConfigPath)
	if err != nil {
		return err
	}
	if exists != g.exists {
		return ErrConfigReloadRestartRequired
	}
	same, err := sameConfigAuthority(ctx, g.declaration, node)
	if err != nil {
		return err
	}
	if !same {
		// 旧连接继续持有启动定义，不能对请求视图发布它从未取得的期望配置。
		return ErrConfigReloadRestartRequired
	}
	return nil
}

// checkMaterials 业务作用：证明候选实际解析的出站凭据仍与被运行连接持有的启动事实一致。
// 参数说明：
// - ctx：逐项核查的共同期限。
// - candidate：已经解析并绑定当前待发布代次的候选。
// 返回：任一活动出站凭据消失或变化都要求重启；其它用途的材料不参与此判断。
func (g *socketClientsReloadGuard) checkMaterials(ctx context.Context, candidate *ConfigSnapshot) error {
	for _, original := range g.materials {
		digest, found, err := socketClientCredentialDigest(ctx, candidate, original.id)
		if err != nil {
			if err == ErrSocketClientSecret {
				return ErrConfigReloadRestartRequired
			}
			return err
		}
		if !found || digest != original.digest {
			// 重连继续持有启动材料，新请求不能被发布成不同材料的混合代次。
			return ErrConfigReloadRestartRequired
		}
	}
	return ctx.Err()
}

// socketClientCredentialDigest 业务作用：在私有校验中短暂读取同代凭据，并在计算比较证据后清除原字节。
// 参数说明：
// - ctx：读取及交付前的取消和期限。
// - snapshot：当前确切的材料快照。
// - id：启用连接已经授权使用的确切身份。
// 返回：只供本实例判断相等的摘要、存在性与固定错误；临时正文不会进入日志或错误。
func socketClientCredentialDigest(ctx context.Context, snapshot *ConfigSnapshot, id string) ([sha256.Size]byte, bool, error) {
	material, found, err := snapshot.CopySecret(ctx, id)
	defer clear(material)
	if canceled := ctx.Err(); canceled != nil {
		return [sha256.Size]byte{}, false, canceled
	}
	if err != nil || len(material) > maxSocketClientToken || !utf8.Valid(material) {
		return [sha256.Size]byte{}, false, ErrSocketClientSecret
	}
	if !found {
		return [sha256.Size]byte{}, false, nil
	}
	return sha256.Sum256(material), true, nil
}
