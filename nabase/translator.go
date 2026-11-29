package nabase

import (
	"context"
	"hash/maphash"
	"maps"
	"sync"
)

const translateStripes = 256

// TranslateAlias 声明一个外部语言标识对应的标准语言。
type TranslateAlias struct {
	Alias    string
	Language string
}

// Translator 持有一个应用范围的翻译设置、缓存和同键排队责任。由 NewTranslator 创建，创建后不得复制。
type Translator struct {
	mu      sync.RWMutex
	enabled bool
	aliases map[string]string
	cache   TranslateCache
	engine  TranslateEngine
	seed    maphash.Seed
	stripes [translateStripes]chan struct{}
}

// NewTranslator 业务作用：为宿主创建相互隔离的翻译实例。
// 参数说明: 无。
// 返回：初始关闭，带默认语言和空内存缓存，没有底层引擎。
func NewTranslator() *Translator {
	translator := &Translator{
		aliases: DefaultTranslateAliases(),
		cache:   &MemoryTranslateCache{},
		seed:    maphash.MakeSeed(),
	}
	for index := range translator.stripes {
		translator.stripes[index] = make(chan struct{}, 1)
	}
	return translator
}

// SetEnabled 业务作用：控制后续调用是否访问翻译缓存及引擎。
// 参数说明：
// - enabled：是否启用此实例的翻译流程。
// 返回：更新此实例的开关，已取到的借用与既有缓存继续有效。
func (translator *Translator) SetEnabled(enabled bool) {
	translator.mu.Lock()
	defer translator.mu.Unlock()
	translator.enabled = enabled
}

// Enabled 业务作用：读取本实例当前的翻译开关。
// 参数说明: 无。
// 返回：已启用时为 true。
func (translator *Translator) Enabled() bool {
	translator.mu.RLock()
	defer translator.mu.RUnlock()
	return translator.enabled
}

// SetCache 业务作用：为后续翻译切换到宿主提供的缓存。
// 参数说明：
// - cache：后续调用选用的缓存，nil 创建空的内存缓存。
// 返回：新的缓存引用已发布，已开始的调用沿原缓存完成。
func (translator *Translator) SetCache(cache TranslateCache) {
	if cache == nil {
		cache = &MemoryTranslateCache{}
	}
	translator.mu.Lock()
	defer translator.mu.Unlock()
	// 只替换后续选择的引用，旧回调与其原缓存仍由调用方持有到真实退出。
	translator.cache = cache
}

// Cache 业务作用：取得当前选用的翻译缓存，供宿主预置或诊断译文。
// 参数说明: 无。
// 返回：本次读取的缓存引用，后来替换不影响该引用。
func (translator *Translator) Cache() TranslateCache {
	translator.mu.RLock()
	defer translator.mu.RUnlock()
	return translator.cache
}

// ReloadCache 业务作用：请求当前缓存按宿主定义重新加载或清空译文。
// 参数说明：
// - ctx：手工重载使用的预算。
// 返回：支持 Reload 的原缓存真实退出。上下文已取消或原缓存无重载能力时无需处理。
func (translator *Translator) ReloadCache(ctx context.Context) {
	if ctx == nil || ctx.Err() != nil {
		return
	}
	if reloadable, ok := translator.Cache().(interface{ Reload(context.Context) }); ok {
		reloadable.Reload(ctx)
	}
}

// SetEngine 业务作用：为后续缓存未命中绑定宿主实现。
// 参数说明：
// - engine：新翻译引擎，nil 清除当前引擎。
// 返回：发布新的选择，原缓存译文继续可读。
func (translator *Translator) SetEngine(engine TranslateEngine) {
	translator.mu.Lock()
	defer translator.mu.Unlock()
	translator.engine = engine
}

// Engine 业务作用：取得当前注入的翻译引擎。
// 参数说明: 无。
// 返回：已设置的原引擎引用或 nil。
func (translator *Translator) Engine() TranslateEngine {
	translator.mu.RLock()
	defer translator.mu.RUnlock()
	return translator.engine
}

// PutAliases 业务作用：在本实例原子发布一组外部语言别名。
// 参数说明：
// - aliases：按写入顺序排列的语言声明，宿主提供稳定的标准语言标签。
// 返回：同一归一键以最后一条声明为准，请求读取完整的配置代次。
func (translator *Translator) PutAliases(aliases ...TranslateAlias) {
	translator.mu.Lock()
	defer translator.mu.Unlock()
	// 整组标签在同一锁内发布，单次翻译不会混用变化前后的两种语言映射。
	for _, alias := range aliases {
		translator.aliases[translateLanguageKey(alias.Alias)] = alias.Language
	}
}

// Aliases 业务作用：获取本实例的当前完整语言目录。
// 参数说明: 无。
// 返回：独立副本，宿主可检查或编辑副本。
func (translator *Translator) Aliases() map[string]string {
	translator.mu.RLock()
	defer translator.mu.RUnlock()
	return maps.Clone(translator.aliases)
}

// NormalizeLanguage 业务作用：使用本实例的目录查询外部语言标签。
// 参数说明：
// - raw：外部语言标识。
// 返回：该目录的标准语言，空白或缺失时回退 DefaultTranslateFallback。
func (translator *Translator) NormalizeLanguage(raw string) string {
	translator.mu.RLock()
	defer translator.mu.RUnlock()
	return resolveTranslateLanguage(translator.aliases, raw)
}

// TranslateTo 业务作用：从默认源语言向指定目标翻译。
// 参数说明：
// - ctx：整次翻译的等待及执行预算。
// - to：需按本实例归一的目标语言。
// - word：原文。
// 返回：缓存或引擎确认的译文，缺失、失败或取消时回退原文。
func (translator *Translator) TranslateTo(ctx context.Context, to, word string) string {
	return translator.TranslateFromTo(ctx, DefaultTranslateSource, to, word)
}

// TranslateFromTo 业务作用：归一语言、查询缓存并在同键责任内取得可复用译文。
// 参数说明：
// - ctx：覆盖缓存、排队与引擎的原业务预算。
// - from：外部来源语言。
// - to：外部目标语言。
// - word：原文及缓存键的正文。
// 返回：已确认的非空白译文。关闭、空白、同语言、未命中、失败或取消时原样返回。
func (translator *Translator) TranslateFromTo(ctx context.Context, from, to, word string) string {
	if ctx == nil || ctx.Err() != nil || IsBlank(word) {
		return word
	}
	translator.mu.RLock()
	if !translator.enabled {
		translator.mu.RUnlock()
		return word
	}
	cache := translator.cache
	from = resolveTranslateLanguage(translator.aliases, from)
	to = resolveTranslateLanguage(translator.aliases, to)
	translator.mu.RUnlock()
	if from == to {
		return word
	}
	key := TranslationCacheKey(from, to, word)
	if text, found := cache.Get(ctx, key); found && !IsBlank(text) {
		if ctx.Err() != nil {
			return word
		}
		return text
	}
	stripe := translator.stripes[maphash.String(translator.seed, key)%translateStripes]
	select {
	case stripe <- struct{}{}:
		// 引擎或缓存尚未退出时保留同键责任。等待者取消只退出自己的调用。
		defer func() {
			<-stripe
		}()
	case <-ctx.Done():
		return word
	}
	if ctx.Err() != nil {
		return word
	}
	if text, found := cache.Get(ctx, key); found && !IsBlank(text) {
		if ctx.Err() != nil {
			return word
		}
		return text
	}
	engine := translator.Engine()
	if engine == nil || ctx.Err() != nil {
		return word
	}
	text, found, err := engine.Translate(ctx, TranslateRequest{
		SourceLang: from,
		TargetLang: to,
		Text:       word,
	})
	if err != nil || !found || IsBlank(text) || ctx.Err() != nil {
		return word
	}
	// 已确认成功才向本次原缓存发布，换代或取消不会把迟到的引擎结果写进新缓存。
	cache.Put(ctx, key, text)
	if ctx.Err() != nil {
		return word
	}
	return text
}
