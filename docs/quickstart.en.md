# Quickstart

[中文](quickstart.md) | [English](quickstart.en.md)

## Toolchain and dependency

Use Go 1.26.4 or newer with the repository go.mod/go.sum. The current module path is `nasa`; no versioned GitHub module installation is assumed. Check out nasa-runtime-go beside your application and run:

```bash
go mod init example.com/task-service
go mod edit -require=nasa@v0.0.0
go mod edit -replace=nasa=../nasa-runtime-go
```

Use your actual checkout path. A future versioned dependency must use the published module path; see [Integration](migration.en.md).

## Runnable task service

Save the following complete program as main.go. It requires no database or Redis. Both components prepare before the shared Gate opens. SIGINT/SIGTERM initiates reverse dependency draining. Source comments are Chinese, matching the repository convention.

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

Expect periodic heartbeat output and one once output. Ctrl+C initiates shutdown. These prints are not durable business acknowledgements. The example callbacks return promptly; a callback ignoring cancellation can outlive the shutdown wait. Process termination is a host policy, not proof of graceful completion.

## More schedules and resources

Register `FixedDelay{Delay: time.Second}` to wait after actual completion, or `Cron{Expr: "0 */5 * * * *", Zone: "UTC"}` for a six-field schedule. Registration takes values rather than mutable pointers and closes at Start. See [nasched](../nasched/README.md) (Chinese) for missed-trigger and rejection semantics.

[naweb](../naweb/README.md) provides routes; the host owns the HTTP listener, TLS, request deadlines and shutdown. Route registration does not install an Application adapter. Prepare resources explicitly, expose narrow interfaces or Handles, and retain one closer. Gate.Admit only wraps short admission steps, never blocking business I/O.

Use [natx.Source](../natx/README.md) for SQL. Configure and probe Redis before injecting it into nadis or cacheable. [Redis infrastructure guide](../nadis/README.en.md) · [Cache reference](../cacheable/README.md)

For durable task state across processes, lease recovery or targeted Fanout, prepare the Redis source, layout and executor described in the RedisJob guide. The example above uses in-process scheduling. [Prepare and run a RedisJob node](../nadis/job/README.en.md#prepare-and-run-a-node)

[Architecture](architecture.en.md) · [Integration](migration.en.md) · [Component index](../README.en.md)
