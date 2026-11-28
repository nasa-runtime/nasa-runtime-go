package napp

import (
	"context"
	"errors"

	"nasa/naml"
	"nasa/nasecret"
	securehttp "nasa/nasecret-http"
)

type preparedNamedHTTPS struct {
	target   namedHTTPSPlan
	snapshot *securehttp.TLSHTTPClientSnapshot
}

// ErrHTTPClientRestartRequired 表示必须重启应用才能改变启用的 HTTPS 名称集合。
var ErrHTTPClientRestartRequired = errors.New("napp: named HTTPS identities require application restart")

// checkFileHTTPClientNames 业务作用：文件候选改变初始启用名称时，在读取任何秘密正文之前拒绝整帧。
// 参数说明：
// - ctx：初始配置声明读取预算。
// - resolution：已经求值但尚未解析材料的整帧候选。
// 返回：名称集合一致时继续；名称移除或新增要求重启，完整结构和材料在发布准备阶段校验。
func (s *ConfigRequestStore) checkFileHTTPClientNames(ctx context.Context, resolution *naml.Resolution) error {
	state := s.state
	state.mu.Lock()
	if state.stopped || state.failed {
		state.mu.Unlock()
		return ErrConfigRequestsClosed
	}
	catalog := state.current.http
	state.mu.Unlock()
	value, _, err := resolution.Lookup(ctx, httpClientsConfigPath)
	if err != nil {
		return err
	}
	fields, _ := value.(map[string]any)
	enabled := 0
	for name, value := range fields {
		plan, _ := value.(map[string]any)
		if flag, _ := plan["enabled"].(bool); !flag {
			continue
		}
		if _, found := catalog[name]; !found {
			return errors.Join(ErrConfigReloadRestartRequired, ErrHTTPClientRestartRequired)
		}
		enabled++
	}
	if enabled != len(catalog) {
		return errors.Join(ErrConfigReloadRestartRequired, ErrHTTPClientRestartRequired)
	}
	return nil
}

// prepareConfigRequestGeneration 业务作用：将 TLS 客户端、普通视图和同代秘密准备为一个发布单元。
// 参数说明：
// - ctx：计划解析、材料复制和 TLS 池准备的共同期限。
// - view：当前宿主候选的完整配置和原同代材料。
// - options：本代材料复制和实际请求预算。
// - previous：已发布的名称目录，nil 表示初代。
// 返回：尚未开放的独立代。拒绝整代时清理已准备材料和全部池，不触碰当前代。
func prepareConfigRequestGeneration(ctx context.Context, view *ConfigView, options nasecret.SnapshotOwnerOptions, previous map[string]preparedNamedHTTPS) (*configRequestGeneration, error) {
	if ctx == nil || !validStoredView(view) {
		return nil, ErrConfigViewInvalid
	}
	plans, err := view.snapshot.namedHTTPSPlans(ctx)
	if err != nil {
		return nil, err
	}
	if previous != nil {
		// 每个句柄只在应用启动时登记，整帧必须维持已经公开的启用目录。
		if len(plans) != len(previous) {
			return nil, ErrHTTPClientRestartRequired
		}
		for _, plan := range plans {
			if _, found := previous[plan.tls.ParticipantID]; !found {
				return nil, ErrHTTPClientRestartRequired
			}
		}
	}
	owner, err := NewConfigViewOwner(ctx, view, options)
	if err != nil {
		return nil, err
	}
	generation := &configRequestGeneration{
		owner:   owner,
		http:    make(map[string]preparedNamedHTTPS, len(plans)),
		version: view.snapshot.version,
		done:    make(chan struct{}),
	}
	delivered := false
	defer func() {
		if !delivered {
			// 任一身份、私钥或信任包失败时，连同之前候选已准备的池一起归还。
			generation.close()
		}
	}()
	for _, plan := range plans {
		snapshot, err := securehttp.PrepareTLSHTTPClient(ctx, view.snapshot.secrets, plan.tls)
		if err != nil {
			if cause := ctx.Err(); cause != nil {
				return nil, cause
			}
			return nil, ErrHTTPClientPlan
		}
		generation.http[plan.tls.ParticipantID] = preparedNamedHTTPS{
			target:   plan,
			snapshot: snapshot,
		}
	}
	if len(plans) != 0 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	delivered = true
	return generation, nil
}

// close 业务作用：在最后一项使用结束后真实归还本代 HTTPS 池与材料。
// 参数说明: 无。
// 返回：只在所有关闭均退出后成功。一次清理异常不会跳过已取得的其它关闭责任。
func (g *configRequestGeneration) close() (err error) {
	ctx := context.Background()
	defer func() {
		g.http = nil
		err = errors.Join(err, g.owner.Close(ctx))
	}()
	for _, endpoint := range g.http {
		defer func() {
			err = errors.Join(err, endpoint.snapshot.Close(ctx))
		}()
	}
	return nil
}
