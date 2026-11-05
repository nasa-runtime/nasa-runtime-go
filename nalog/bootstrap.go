package nalog

import (
	"log/slog"
	"os"
	"unicode/utf8"
)

var bootstrapEnvironmentFault EventGate
var bootstrapDefaultFault EventGate

// bootstrapEnvironmentFilter 业务作用：只在启动入口读取环境级别覆盖，显式运行期配置不受环境反复覆盖。
// 参数说明：
// - fallback：已经编译通过的启动默认规则。
// 返回：有效 RUST_LOG 优先，包括显式空值关闭；未设置时使用默认值，无效环境返回默认值和原因供入口裁决。
func bootstrapEnvironmentFilter(fallback *levelFilter) (*levelFilter, error) {
	expression, exists := os.LookupEnv("RUST_LOG")
	if !exists {
		return fallback, nil
	}
	if !utf8.ValidString(expression) {
		return fallback, ErrInvalidLevel
	}
	filter, err := compileFilter(expression)
	if err != nil {
		return fallback, err
	}
	return filter, nil
}

// installDefaultHandler 业务作用：首次安装共享 handler 和预先裁决的启动规则，避免初始化时重复读取可变环境。
// 参数说明：
// - filter：本次启动已经验证的规则。
// 返回：本次完成首次安装为 true；后续调用不覆盖已有规则，所有输出锁在返回前释放。
func installDefaultHandler(filter *levelFilter) bool {
	installed := false
	initOnce.Do(func() {
		outputs.Lock()
		outputs.current.level = filter.root.slogLevel()
		outputs.current.filter = filter
		outputs.Unlock()
		slog.SetDefault(slog.New(&patternHandler{consoleColor: isTerminal(os.Stdout)}))
		installed = true
	})
	return installed
}
