# 快速开始

[中文](quickstart.md) | [English](quickstart.en.md)

## 工具链与依赖

使用 Go 1.26.4 或更新版本，依赖以 go.mod/go.sum 为准。当前模块名是 `nasa`，不能把仓库路径直接当作已发布的 Go 模块版本。将源码检出为应用相邻的 nasa-runtime-go 目录，在自己的应用执行：

```bash
go mod init example.com/task-service
go mod edit -require=nasa@v0.0.0
go mod edit -replace=nasa=../nasa-runtime-go
```

替换路径由实际检出位置决定，外部应用不要复制维护者的工作目录。正式使用版本化模块前须采用仓库实际发布的 module 路径，见 [接入与升级](migration.md)。

## 最小可运行任务服务

将下面完整程序保存为应用的 main.go。它不需要数据库或 Redis：所有组件成功后开放同一个 Gate，触发一次性和固定频率任务，收到 SIGINT/SIGTERM 后按反向依赖排干。

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os/signal"
	"syscall"
	"time"

	"nasa/napart"
	"nasa/napp"
	"nasa/nasched"
)

// main 业务作用：启动任务服务，并在退出信号到达后等待受理责任结束。
// 参数说明: 无。
// 返回：正常停机退出；启动或关闭失败时以非零状态结束进程。
func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

// run 业务作用：按依赖装配执行器和调度器，只在共同就绪后触发任务。
// 参数说明: 无。
// 返回：启动及有期限停机的结果；关闭超时不代表正文已被终止。
func run() error {
	stop, cancelSignal := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancelSignal()
	var runner *napart.Runner
	var scheduler *nasched.Scheduler
	var activation <-chan struct{}
	app, err := napp.New(
		napp.Component{
			Name: "runner",
			Prepare: func(ctx context.Context, scope *napp.Scope) error {
				var err error
				runner, err = napart.NewRunner(napart.RunnerConfig{
					Partitions: 4,
					Capacity:   32,
					Admission:  scope.Gate(),
				})
				return err
			},
			StopAdmission: func() {
				if runner != nil {
					runner.StopAdmission()
				}
			},
			Drain: func(ctx context.Context) error {
				if runner == nil {
					return nil
				}
				return runner.Wait(ctx)
			},
		},
		napp.Component{
			Name:         "scheduler",
			Dependencies: []string{"runner"},
			Prepare: func(ctx context.Context, scope *napp.Scope) error {
				activation = scope.Gate().Activation()
				var err error
				scheduler, err = nasched.NewScheduler(runner, 8)
				if err != nil {
					return err
				}
				if err := scheduler.Register("once", "startup", nasched.OneShot{
					Delay: 100 * time.Millisecond,
				}, once); err != nil {
					return err
				}
				return scheduler.Register("heartbeat", "status", nasched.FixedRate{
					Period:      time.Second,
					MaxInFlight: 1,
				}, heartbeat)
			},
			Start: func(context.Context) error {
				return scheduler.Start(activation)
			},
			StopAdmission: func() {
				if scheduler != nil {
					scheduler.StopAdmission()
				}
			},
			Drain: func(ctx context.Context) error {
				if scheduler == nil {
					return nil
				}
				return scheduler.Wait(ctx)
			},
		},
	)
	if err != nil {
		return err
	}
	startup, cancelStartup := context.WithTimeout(stop, 5*time.Second)
	err = app.Start(startup)
	cancelStartup()
	if err != nil {
		// 启动预算可能已经取消，使用独立等待期限继续回收部分准备的资源。
		cleanup, cancelCleanup := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancelCleanup()
		return errors.Join(err, app.Shutdown(cleanup))
	}

	<-stop.Done()
	// 关闭先撤销业务准入，再等待任务真实退出；本期限只限制宿主等待。
	shutdown, cancelShutdown := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelShutdown()
	return app.Shutdown(shutdown)
}

// once 业务作用：示范开放后的一次性业务动作。
// 参数说明：
// - ctx：已受理执行的协作取消信号。
// 返回：取消时返回原因，否则输出一次状态。
func once(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	fmt.Println("once")
	return nil
}

// heartbeat 业务作用：示范受容量限制的周期状态输出。
// 参数说明：
// - ctx：已受理执行的协作取消信号。
// 返回：取消时返回原因，否则输出当前状态。
func heartbeat(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	fmt.Println("heartbeat")
	return nil
}
```

```bash
go mod tidy
go run .
```

程序输出 heartbeat 和一次 once；按 Ctrl+C 触发停机。日志输出不是持久业务确认。示例任务会快速响应取消；业务正文若不退出，关闭等待会失败，进程退出策略由宿主负责，不能声称强制退出完成了优雅排干。

## 固定延迟与 cron

在 Scheduler 的 Prepare 阶段继续 Register：`FixedDelay{Delay: time.Second}` 在真实完成后等待一秒；`Cron{Expr: "0 */5 * * * *", Zone: "UTC"}` 每五分钟尝试一次。用结构体值注册，不传指针。各类型的错过触发、重叠和拒绝规则见 [nasched](../nasched/README.md)。

## HTTP 与外部资源

HTTP 路由使用 [naweb](../naweb/README.md)，listener、请求期限、TLS 与 Shutdown 由宿主拥有。路由注册不自动把服务器纳入 Application。将资源放入 Component.Prepare，业务使用小接口或资源 Handle，关闭留给唯一 owner；避免在持有 Gate 锁的 Admit 回调中执行 HTTP、SQL 或其它阻塞正文。

SQL 使用 [natx.Source](../natx/README.md)，Redis 客户端先配置和探测，再传给 [nadis](../nadis/README.md) 或 [cacheable](../cacheable/README.md)。只有配置中声明并接线的组件才拥有生命周期保证。

需要跨进程保留任务状态、自动恢复租约或定向 Fanout 时，按 [RedisJob 接入与运行](../nadis/job/README.md#接入与运行) 准备 Redis 来源、布局及执行节点。本页的最小服务使用进程内触发器。

## 后续阅读

[架构](architecture.md) · [受管能力](managed-capabilities.md) · [部署](deployment.md) · [运维](operations.md) · [组件索引](../README.md)
