# xxl-job-executor v0.0.3

XXL-JOB 的 Go 执行器，使用 Go 1.25 或更高版本。支持自动注册、BEAN 任务、GLUE 脚本、分片广播、执行结果回调和日志查询。

v0.0.3 对接 Asseto 的 `xxl-job-main` 调度中心，使用 XXL-JOB 3.5.0 协议，只接收 `/trigger` 下发的任务。已有 v0.0.2 节点的服务，请先阅读[滚动升级](#滚动升级)。

## 快速接入

在业务项目的 Go 模块目录中安装或升级到 v0.0.3。

```sh
go get github.com/Silas-Zhu/xxl-job-executor@v0.0.3
```

### 1. 配置执行器组

在调度中心创建或选择一个执行器组，注册方式选择「自动注册」。下面的示例从环境变量读取配置。

| 环境变量 | 对应配置 | 填写说明 |
| --- | --- | --- |
| `XXL_JOB_ADMIN_URL` | `ServerAddrs` | 调度中心根地址，包含部署路径，例如 `http://localhost:17979/xxl-job-admin`，不要追加 `/api` |
| `XXL_JOB_APPNAME` | `AppName` | 与执行器组的 AppName 完全一致 |
| `XXL_JOB_ACCESS_TOKEN` | `AccessToken` | 使用执行器组的令牌。若调度中心为存量组保留了全局令牌，未设置组令牌时使用该全局令牌 |

执行器默认监听 `8081` 端口，自动选取已启用网卡上的第一个非回环 IPv4 地址注册。容器或多网卡部署时，确认调度中心能访问注册的 IP 和端口。内网直接使用 HTTP，保留 AppName 和令牌鉴权。如需指定注册地址，可设置 `AdvertiseURL` 为 `http://10.0.0.8:8081/`。

### 2. 注册任务

在业务项目中引入 `github.com/Silas-Zhu/xxl-job-executor`，在调用 `Run()` 前注册任务。示例中的 `helloJob` 会读取任务参数并记录当前分片。

```go
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	xxl "github.com/Silas-Zhu/xxl-job-executor"
	"github.com/Silas-Zhu/xxl-job-executor/logger"
	"github.com/Silas-Zhu/xxl-job-executor/option"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	client := xxl.NewXxlClient(option.ClientOptions{
		ServerAddrs: []string{os.Getenv("XXL_JOB_ADMIN_URL")},
		AppName:     os.Getenv("XXL_JOB_APPNAME"),
		AccessToken: os.Getenv("XXL_JOB_ACCESS_TOKEN"),
	})
	if err := client.TryRegisterJob("helloJob", helloJob); err != nil {
		return err
	}
	done := make(chan error, 1)
	go func() { done <- client.Run() }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return client.Shutdown(shutdown)
	}
}

func helloJob(ctx context.Context) error {
	name, ok := xxl.GetParam(ctx, "name")
	if !ok || name == "" {
		return fmt.Errorf("缺少任务参数 name")
	}
	index, total := xxl.GetSharding(ctx)
	logger.Info(ctx, fmt.Sprintf("Hello %s, shard=%d/%d", name, index, total))
	return nil
}
```

`Run()` 先绑定端口，再注册节点。启动失败时返回错误，启动成功后阻塞当前协程。

- 动态注册使用 `TryRegisterJob`。重复注册返回可通过 `errors.Is(err, handler.ErrDuplicateHandler)` 判断的错误。原有 `RegisterJob` 对无效输入仍会触发 panic。
- `Close()` 拒绝新任务、取消已接收的任务、关闭监听和已有连接、注销节点并等待回调。重复调用返回同一次关闭的结果。`ExitApplication()` 也会执行完整关闭流程，失败时记录日志。
- `Shutdown(ctx)` 限制调用方等待时间。超时后，清理流程只在进程仍运行时继续。若退出前必须确认注销结果，在进程结束前调用 `Close()`。
- 调度中心的 HTTP 错误和业务拒绝可通过 `errors.As` 提取 `*admin.ResponseError`，网络错误保留原始错误链。

### 3. 验证执行结果

1. 启动执行器，确认调度中心的执行器组中出现当前节点地址。
2. 新建任务，运行模式选择 `BEAN`，JobHandler 填写 `helloJob`，执行参数填写 `name=World`。多个参数用逗号分隔，例如 `name=World,mode=test`。
3. 手动执行一次，确认调度结果和执行结果均成功。单节点执行时，滚动日志中应出现 `Hello World, shard=0/1`。

分片序号从 0 开始。两个节点使用「分片广播」时，两份日志应分别显示 `0/2` 和 `1/2`。

日志按任务触发日期写入 `/data/applogs/xxl-job/jobhandler/`。若进程没有该目录的写权限，可通过环境变量 `XXL_JOB_LOG_PATH` 指定可写目录。该目录应由执行器独占，禁止其他账号写入。脚本在执行期间使用独占文件，结束后删除。需要检查写入错误时使用 `logger.Write(ctx, ...)`，普通运行日志可使用 `logger.Info(ctx, ...)`。

## 业务错误与回调

业务函数返回的错误原文会写入任务日志和回调的 `handleMsg`。例如示例任务缺少 `name` 时，调度中心的执行结果为 `500`，执行说明为「缺少任务参数 name」。Asseto 调度中心也会把执行说明用于告警。避免在错误中拼接令牌和密码。

回调发送失败时，执行器尝试其他已配置的调度中心，每个地址最多一次。全部失败后在执行器进程日志中记录 `logId`、`handleCode` 和失败原因。调度中心返回的业务拒绝信息可通过 `admin.ResponseError.Message` 读取。

`Close()` 和 `Shutdown(ctx)` 等待已接收任务完成回调，历史回调失败不会导致关闭报错。关闭监听和注销节点的错误仍会返回。执行器不持久化失败回调，也不会因回调失败自动重跑任务。网络超时时应先按 `logId` 核实执行记录。

## 任务执行规则

| 阻塞策略 | 同一任务已有执行或排队记录时的行为 |
| --- | --- |
| `SERIAL_EXECUTION` | 按入队顺序依次执行 |
| `DISCARD_LATER` | 拒绝新触发，调度结果返回业务码 `500` |
| `COVER_EARLY` | 取消当前任务和排队任务，分别回调失败，启动新任务 |

同一任务中正在执行或排队的 `logId` 不会重复入队。入队失败时直接返回调度失败。成功入队后，执行结果通过回调上报，成功为 `200`，失败或取消为 `500`，执行器的 `executorTimeout` 到期为 `502`。业务函数自行返回的 `context.DeadlineExceeded` 计为 `500`。

`executorTimeout` 从任务开始执行时按秒计时。排队时间、业务函数返回后的错误格式化和失败日志写入耗时均不计入。**BEAN 任务需要主动响应 `ctx.Done()`**，并将 `ctx` 传给数据库和网络调用。超时后执行器会按时回调，串行队列仍等待原函数退出。终止或覆盖任务时，忽略取消信号的函数可能继续运行。

### 脚本授权

默认支持内置 GLUE 类型。可按执行器组设置 `AllowedScripts`。

| 配置 | 行为 |
| --- | --- |
| 未配置或 `nil` | 允许全部内置脚本类型 |
| `[]string{}` | 只运行 BEAN |
| `[]string{"GLUE_SHELL"}` | 允许 BEAN 和 Shell |

内置类型为 `GLUE_SHELL`、`GLUE_PYTHON`、`GLUE_NODEJS`、`GLUE_PHP` 和 `GLUE_POWERSHELL`。脚本以执行器账号运行，继承 `PATH`、`LANG`、`TZ`、`SystemRoot`。超时由调度中心的 `executorTimeout` 控制，非正数不设置执行时限。标准输出和错误输出直接写入本地任务日志，不按大小截断。

GLUE 脚本按顺序接收原始任务参数、分片序号和分片总数。执行器使用本机的 `bash`、`python3`、`node`、`php` 或 `pwsh`，未安装 `pwsh` 时尝试 `powershell`。

Linux 和 macOS 上取消脚本时会终止本次执行的进程组。自行脱离进程组的子进程不在此范围内。其他平台仅终止解释器进程。

## 滚动升级

Asseto 调度中心按 AppName 和自动注册地址记录协议，允许 v0.0.2 和 v0.0.3 在同一组内运行。分片广播时按节点选择接口。

| 执行器版本 | 自动注册时的 `XXL-JOB-APPNAME` | 任务下发 | 回调请求体 |
| --- | --- | --- | --- |
| v0.0.2 | 不发送 | `POST /run` | JSON 数组 |
| v0.0.3 | 与 `registryKey` 一致 | `POST /trigger` | 包含 `callbackList` 的 JSON 对象 |

手动录入的地址统一使用 `/trigger`，不能用于 v0.0.2 节点。调度失败后不会切换接口重发。

1. 先按调度中心仓库的 `doc/upgrade-3.5.0.md` 完成数据库迁移和调度中心升级，确认旧节点能正常执行任务。
2. 同组节点使用相同的 AppName 和令牌，每个在线节点使用独立地址。逐个上线 v0.0.3 节点，验证注册、触发、回调和日志后，再下线对应的旧节点。
3. 依赖分片的 BEAN 任务应等组内节点全部升级并验证分片后再启用。v0.0.2 的 `GetSharding()` 会返回 `0/0`。

如需回滚调度中心，先将执行器恢复到 v0.0.2 和原全局令牌，再恢复旧调度中心。

### Go 接口迁移

通过 `XxlClient` 注册和运行任务的业务代码可沿用现有接口。直接使用底层包的项目需检查以下变更。

| 原调用 | v0.0.3 调整 |
| --- | --- |
| `executor.NewHttpServer`、`Executor.SetServer`、`RequestProcess.RequestProcess` | HTTP 服务改为标准库 `net/http`，传入 `http.Handler` 或 `*http.Server`。请求处理器已实现 `ServeHTTP` |
| `handler.JobQueue`、`JobHandler.QueueMap`、手动加锁或启动消费者 | 队列和锁已私有化。使用 `JobHandler.PutJobToQueue` 入队，`HasRunning` 查询，`CancelJob` 取消单个任务，`Stop` 停止接收所有任务。独立的 `queue.Queue` 仍可使用 |
| `RegisterExecutor()`、`XxlAdminServer.CallbackAdmin(...)` | 增加 `error` 返回值，注意同步修改相关接口声明和测试替身 |
| `admin.RegisterJobExecutor`、`RemoveJobExecutor`、`ApiCallback` | 超时时间必须大于零。业务码非 `200` 时同时返回响应字段和错误 |

## 配置与协议

| `option.ClientOptions` 字段 | 默认值 | 用途 |
| --- | --- | --- |
| `ServerAddrs` | `http://localhost:8080/xxl-job-admin/` | 调度中心地址列表，支持配置多个地址 |
| `ListenIP` | 空 | 默认监听所有网卡。可指定业务内网 IP |
| `AdvertiseURL` | 空 | 指定内网 HTTP 地址。补齐末尾斜杠后最长 255 个字符，不能含未转义的逗号。只允许一个端口，范围为 1–65535。IPv6 地址须加方括号，如 `http://[fd00::8]:8081/`。留空时根据监听 IP 或网卡自动生成 |
| `AllowedScripts` | `nil` | 默认允许内置脚本，显式空切片只允许 BEAN |
| `MaxActiveJobs` | `0`（不限） | 活动队列上限。已取消但未退出的函数仍占名额 |
| `MaxPendingJobs` | `0`（不限） | 所有队列待执行任务总数上限，含尚未出队的首个任务 |
| `AppName` | `go-executor` | 执行器组标识 |
| `AccessToken` | 空 | 双向鉴权令牌，运行时必须配置非空值 |
| `ClientPort` | `8081` | 执行器监听和注册的端口 |
| `BeatTime` | `20s` | 自动续约间隔 |
| `Timeout` | `5s` | 执行器请求调度中心的 HTTP 超时时间 |

显式设置上限且容量不足时，新触发返回业务码 `500`，已有任务继续执行。限制只在进程内生效。对于 `COVER_EARLY`，新旧任务会短暂同时占用名额，须预留余量。调度中心请求沿用 Go 标准环境代理配置，使用代理时可通过 `NO_PROXY` 排除内网地址。请求体和日志限制见 [安全审计报告](SECURITY.md)。

注册、续约、注销和回调均携带 `XXL-JOB-APPNAME` 与 `XXL-JOB-ACCESS-TOKEN`。执行器也会校验调度中心发来的这两个请求头。日志查询使用 `logDateTime` 传递时间，查询结果放在响应的 `data` 字段中。

`/log` 从 `fromLineNum` 指定的行开始读取，行号从 1 开始。任务运行时只返回已换行的完整行，结束后也会返回没有换行符的末行。每页读满 1 MiB 后在行尾停止。如仍有后续内容，末尾显示下一行号。整页超过 2 MiB 仍无法在行尾结束时返回错误，需查阅本地原始日志。Asseto 已完成任务页面只拉取第一页。收到日志后用 `toLineNum + 1` 继续读取。尚未写入首条日志时保持当前行号重试，调度中心根据任务回调判定是否结束。本地 `logger.ReadLogResult` 仍返回指定行起的全部内容。

## 测试

在仓库根目录执行。本次回归使用 Go 1.25.12、Bash、可用的非回环 IPv4 地址和本机监听权限。测试自行启动模拟调度中心，不需要业务数据库或生产令牌。

```sh
go version
go vet ./...
go build ./...
go test -count=1 ./...
go test -race -shuffle=on -count=50 -timeout=90s ./...
go test -coverpkg=./... -coverprofile=coverage.out ./...
go tool cover -func=coverage.out
go test ./handler -run '^$' -bench '^BenchmarkBeanParse$' -benchmem -count=3
```

排查偶发并发失败时，将 `-shuffle=on` 替换成失败输出中的随机种子。用下面的命令单独检查关闭、取消和超时。

```sh
go test -race -run 'Test(ClientRunAndClose|ShutdownDeadlineAndUnregisterFailure|ShutdownReportsOnlyUnregisterFailure|FailedCallbackDoesNotFailShutdown|CanceledShutdownRejectsNewWork|ClientStartupFailure)$' .
go test -race -run 'Test(QueueStrategies|TimeoutPreservesSerialExecution|CallbackTimeoutClassification|ScriptCancellationStopsChildren|LogBeforeFirstWriteAndPaging)$' ./handler
```

上线前在隔离调度中心用两个节点运行分片广播。分别验证正常返回、返回错误和超过任务时限的回调码为 `200`、`500`、`502`。核对日志增量读取时没有跳行或重复，关闭后两个节点均从注册表移除。

[版本记录](CHANGELOGS.md)
