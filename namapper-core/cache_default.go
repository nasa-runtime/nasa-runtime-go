package namapper_core

import (
	"context"
	"errors"
	"sync/atomic"
)

var (
	ErrMapperCacheDefaultMissing  = errors.New("namapper: default L2 cache is not installed")
	ErrMapperCacheDefaultConflict = errors.New("namapper: default L2 cache is already installed")
)

var defaultMapperCache atomic.Pointer[MapperCacheOwner]

// MapperCacheOwner 持有一个默认 L2 的进程内发布及撤销责任。
type MapperCacheOwner struct {
	cache SingleFlightMapperL2Cache
}

// InstallDefaultMapperL2Cache 业务作用：把已准备的原 L2 安装为新建 Mapper 的进程默认入口。
// 参数说明：
// - cache：已完成外部能力确认且移交默认缓存准入和排干责任的原 L2。
// 返回：唯一安装凭证；已经关闭、未初始化或已有安装时拒绝，不改变现役缓存。
func InstallDefaultMapperL2Cache(cache *SingleFlightMapperL2Cache) (*MapperCacheOwner, error) {
	if cache == nil || cache.state == nil {
		return nil, ErrMapperCacheInvalid
	}
	owner := &MapperCacheOwner{cache: *cache}
	state := owner.cache.state
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.closed {
		return nil, ErrMapperCacheClosed
	}
	// 检查同一缓存的准入并发布唯一入口；重复安装不会换掉正在服务的代次。
	if !defaultMapperCache.CompareAndSwap(nil, owner) {
		return nil, ErrMapperCacheDefaultConflict
	}
	return owner, nil
}

// ResolveMapperL2Cache 业务作用：新建 Mapper 时固定显式绑定或当前默认缓存代次，后续换代不能改写已有句柄。
// 参数说明：
// - explicit：业务显式绑定的缓存，nil 时才读取进程默认槽。
// 返回：绑定副本；未初始化的显式缓存返回无效声明，缺失或正在关闭的默认缓存返回未安装。
func ResolveMapperL2Cache(explicit *SingleFlightMapperL2Cache) (SingleFlightMapperL2Cache, error) {
	if explicit != nil {
		if explicit.state == nil {
			return SingleFlightMapperL2Cache{}, ErrMapperCacheInvalid
		}
		return *explicit, nil
	}
	owner := defaultMapperCache.Load()
	if owner == nil {
		return SingleFlightMapperL2Cache{}, ErrMapperCacheDefaultMissing
	}
	state := owner.cache.state
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.closed {
		return SingleFlightMapperL2Cache{}, ErrMapperCacheDefaultMissing
	}
	return owner.cache, nil
}

// StopAdmission 业务作用：关闭本代及旧查询句柄的共享缓存准入并撤下自己的默认入口。
// 参数说明: 无。
// 返回：同步收回准入，不等待已接纳的加载和失效工作，不撤销别的代次。
func (o *MapperCacheOwner) StopAdmission() {
	if o == nil || o.cache.state == nil {
		return
	}
	state := o.cache.state
	state.mu.Lock()
	defer state.mu.Unlock()
	// 先关闭旧句柄，再撤下本代发布；迟到的停机不能清除后来安装的默认入口。
	state.closed = true
	defaultMapperCache.CompareAndSwap(o, nil)
	state.finishDrain()
}

// Close 业务作用：停用本代默认入口并等待原同步缓存工作真实结束后交还后端依赖。
// 参数说明：
// - ctx：本次观察的停机预算，取消时在途责任由原 owner 继续持有。
// 返回：已经排干时成功；期限内未排干时返回预算错误，可再次观察。
func (o *MapperCacheOwner) Close(ctx context.Context) error {
	if ctx == nil || o == nil || o.cache.state == nil {
		return ErrMapperCacheInvalid
	}
	o.StopAdmission()
	select {
	case <-o.cache.state.done:
		return nil
	case <-ctx.Done():
		// 最后再复验真实退出，避免原预算已经用完时把排干事实永久留为待完成。
		select {
		case <-o.cache.state.done:
			return nil
		default:
			return ctx.Err()
		}
	}
}
