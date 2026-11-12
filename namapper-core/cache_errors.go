package namapper_core

// MapperCacheErrorPolicy 由查询声明冻结，零值保持严格失败；绕过不授予数据库重试或准入豁免。
type MapperCacheErrorPolicy uint8

const (
	MapperCacheErrorsStrict MapperCacheErrorPolicy = iota
	MapperCacheErrorsBypass
)
