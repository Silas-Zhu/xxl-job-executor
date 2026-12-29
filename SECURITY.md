# v0.0.3 安全审计与上线检查

审计日期为 2026-12-29。范围覆盖 v0.0.3 的 Go 源码、测试、模块依赖和接入示例，以 v0.0.2（`778e0e3`）为基线。协议参照 Asseto `xxl-job-main`。只读核对了业务端的接入代码，未修改业务仓库、调度中心或线上配置。

风险等级按潜在影响和成立条件评估。表中的高风险包含需要部署方控制的信任边界。未验证线上暴露情况，未进行攻击性测试。依赖公告、代码审查和本机联调的证据分别列出。

## 内网部署检查

1. SDK 使用 Go 1.25 语言版本，不指定工具链。兼容性测试与漏洞扫描使用的版本不同，扫描结论只适用于扫描时的构建环境。
2. 内网使用 HTTP，限制执行器端口只对调度中心开放。按执行器组管理令牌。配置系统代理时，将内网地址加入 `NO_PROXY`。
3. 只跑 BEAN 的节点可显式设置 `AllowedScripts: []string{}`。未配置时保留内置 GLUE 支持。检查脚本执行账号、日志目录属主与磁盘保留策略。
4. 业务错误原文会进入任务日志、调度记录及告警渠道，业务代码应避免返回凭据。

## 代码与运行风险清单

| 编号 | 级别 | 风险与成立条件 | 处理结果及剩余责任 |
| --- | --- | --- | --- |
| S01 | 高 | 有效调度凭据原先可直接下发所有支持的脚本，脚本具备服务账号权限 | [任务准入](handler/job_handler.go) 默认兼容所有内置脚本。显式空切片禁用脚本，也可按类型授权。限制执行器系统权限和挂载目录 |
| S02 | 高 | 子进程继承宿主环境，业务密钥可能进入解释器 | [脚本执行](handler/execute_handler.go) 仅保留 PATH、LANG、TZ、SystemRoot。PATH 和解释器安装目录必须可信。环境过滤无法隔离同账号进程、文件或命令行参数 |
| S03 | 高 | 脚本文件按任务和版本复用，源码会残留，且旧执行路径可受外部修改的 JobTag 影响 | 每次创建独占随机文件，正常返回、报错和取消均执行清理。强杀进程后仍可能残留，旧版 gluesource 需按保留策略清理 |
| S04 | 高 | 明文传输和默认全网卡监听可能暴露令牌、任务参数和日志 | [监听与注册](executor/executor.go) 支持指定内网 ListenIP 和 HTTP AdvertiseURL。HTTP 链路不加密，需限制网络访问范围 |
| S05 | 高 | AppName 和静态令牌代表组级权限。持有者可访问该组的任务控制及日志接口 | [请求验证](handler/request_process.go) 拒绝缺失、重复和不匹配的鉴权头，令牌使用标准库恒时比较。继续使用 Asseto 共享令牌协议，无逐请求签名、操作级授权和跨节点防重放。按组独立生成、保管和轮换令牌 |
| S06 | 高 | 活动队列与待执行数无界，取消后尚未退出的 BEAN 仍占用资源 | [任务队列](handler/job_queue.go) 支持按需设置 MaxActiveJobs 和 MaxPendingJobs，默认不限制。设置上限时，取消后未退出的函数仍占用名额 |
| S07 | 高 | 多个大请求、超多参数和日志编码可能同时放大内存开销 | [HTTP 服务](executor/executor.go) 限制 256 条连接，读头、读写各配置 3 秒，空闲 15 秒，头部配置 16 KiB。触发请求体 5 MiB，其余 4 KiB。无额外参数个数、字段大小或业务请求并发限制 |
| S08 | 高 | 其他账号能修改日志子目录时，符号链接可能使读写越过日志根目录 | [日志读写](logger/logger.go) 使用 os.Root 和文件类型检查，新建目录 0700、日志 0600。根目录仍须可信，禁止其他账号写入、挂载和创建硬链接。参见 [Go 目录访问边界](https://go.dev/blog/osroot) |
| S09 | 高 | 原始异常、panic、调用栈可能通过任务日志、回调和告警传播 | [执行入口](handler/execute_handler.go) 与 [回调](handler/request_process.go) 保留业务错误及 panic 信息，不额外转发堆栈。调度中心可能转发告警，敏感内容由业务方处理 |
| S10 | 中 | 两个应用共享日志根目录时，按日期和 logId 查找的文件缺少应用隔离 | 每个执行器组设置独占的 XXL_JOB_LOG_PATH，独立账号及卷。SDK 保留既有日期目录格式，无法识别共享目录中文件的业务归属 |
| S11 | 中 | 远程日志读取遇到超长行时内存缺少硬上限，已结束任务的页面只拉一次 | [远程读取](logger/logger.go) 约 1 MiB 后按行分页，有下一页时显示行号提示。2 MiB 仍无法结束当前页则报错。大偏移仍需从头扫描。本地 ReadLogResult 为兼容保留全量读取 |
| S12 | 中 | 长脚本、持续输出和残留子进程消耗执行器及磁盘资源 | 超时按调度中心配置执行，未设置时不限时。Linux 与 macOS 取消脚本时终止同组进程。脱离进程组的子进程和其他平台子进程需系统级隔离 |
| S13 | 中 | 调度中心请求继承宿主的代理与默认传输设置，可能超出预期信任范围 | [调度客户端](admin/admin_api.go) 使用专用连接池并遵循环境代理。禁止自动重定向及透明压缩，响应头上限 32 KiB、正文 1 MiB。检查 NO_PROXY 配置 |
| S14 | 中 | 相同任务在完成、覆盖、重启或切换节点后可能再执行 | 活动队列内按 logId 去重。没有持久化执行账本，跨节点及跨进程的业务幂等仍由业务系统保证 |
| S15 | 中 | 未确认的回调可能掩盖已完成的业务操作，盲目重试可能造成重复处理 | [回调](handler/request_process.go) 失败时按 logId、执行码和错误原因记录，关闭时等待回调结束，历史失败不计入关闭错误。没有持久化补偿，需监控进程日志 |
| S16 | 中 | 历史日志和业务显式写入没有总量上限 | 远程查询按页限量，本地脚本输出不截断。日志总量、保留周期、轮转和磁盘配额由宿主或日志平台管理 |
| S17 | 中 | 旧工具链和传递依赖有公开安全公告 | 移除 fasthttp 及全部传递依赖。下表为历史公告复查记录。业务主模块应使用实际构建工具链扫描完整依赖图 |

## 依赖公告逐项核对

扫描器为 govulncheck v1.11.0。改造前模块检查命中 4 条第三方公告，另以 Go 1.25.14 做符号分析，命中 16 条标准库公告及 1 条第三方公告。两组有 1 条重叠，去重共 20 条。以下结果对应指定扫描配置，不能推断所有调用路径在部署中均可触发。初始默认 Go 1.25.9 未单独做符号扫描。检查口径见 [Go 漏洞管理说明](https://go.dev/doc/security/vuln/)。

| 公告 | 组件与公告主题 | 基线证据 | 处理 |
| --- | --- | --- | --- |
| [GO-2026-7052](https://pkg.go.dev/vuln/GO-2026-7052) | net/http/httputil 反向代理处理尾部字段的 CPU 开销 | 符号 | Go 1.26.12 复查通过 |
| [GO-2026-7051](https://pkg.go.dev/vuln/GO-2026-7051) | net/http 国际化域名处理的 CPU 开销 | 符号 | Go 1.26.12 复查通过 |
| [GO-2026-7049](https://pkg.go.dev/vuln/GO-2026-7049) | net/http HTTPS 代理连接池的归属判断 | 符号 | Go 1.26.12 复查通过 |
| [GO-2026-7039](https://pkg.go.dev/vuln/GO-2026-7039) | mime/multipart 请求头内存持有 | 符号 | Go 1.26.12 复查通过 |
| [GO-2026-7037](https://pkg.go.dev/vuln/GO-2026-7037) | MIME 类型解析的额外内存分配 | 符号 | Go 1.26.12 复查通过 |
| [GO-2026-6888](https://pkg.go.dev/vuln/GO-2026-6888) | brotli v1.0.5 解压内存开销 | 模块和符号 | 移除依赖 |
| [GO-2026-6859](https://pkg.go.dev/vuln/GO-2026-6859) | net/http 请求体限制及头部处理的并发异常 | 符号 | Go 1.26.12 复查通过 |
| [GO-2026-6809](https://pkg.go.dev/vuln/GO-2026-6809) | crypto/x509 中间证书信任更新 | 符号 | Go 1.26.12 复查通过 |
| [GO-2026-6617](https://pkg.go.dev/vuln/GO-2026-6617) | net/http HTTP/2 头部编码器并发异常 | 符号 | Go 1.26.12 复查通过 |
| [GO-2026-6613](https://pkg.go.dev/vuln/GO-2026-6613) | net/http HTTP/1 CONNECT 成功响应的连接同步 | 符号 | Go 1.26.12 复查通过 |
| [GO-2026-6612](https://pkg.go.dev/vuln/GO-2026-6612) | net/http HTTP/2 流量控制记账 | 符号 | Go 1.26.12 复查通过 |
| [GO-2026-6611](https://pkg.go.dev/vuln/GO-2026-6611) | net/http HTTP/2 窗口调整的 CPU 开销 | 符号 | Go 1.26.12 复查通过 |
| [GO-2026-6610](https://pkg.go.dev/vuln/GO-2026-6610) | net/http HTTP/2 传输头部校验 | 符号 | Go 1.26.12 复查通过 |
| [GO-2026-6608](https://pkg.go.dev/vuln/GO-2026-6608) | MIME 头部解析的内存限制 | 符号 | Go 1.26.12 复查通过 |
| [GO-2026-6607](https://pkg.go.dev/vuln/GO-2026-6607) | crypto/tls ECH 扩展引用校验 | 符号 | Go 1.26.12 复查通过 |
| [GO-2026-6605](https://pkg.go.dev/vuln/GO-2026-6605) | net/http HTTP/1 CONNECT 拒绝响应的连接同步 | 符号 | Go 1.26.12 复查通过 |
| [GO-2026-6603](https://pkg.go.dev/vuln/GO-2026-6603) | net/http HTTP/2 尾部字段的内存开销 | 符号 | Go 1.26.12 复查通过 |
| [GO-2026-4950](https://pkg.go.dev/vuln/GO-2026-4950) | fasthttp v1.46.0 路径解释与授权一致性 | 模块 | 移除依赖 |
| [GO-2026-6865](https://pkg.go.dev/vuln/GO-2026-6865) | compress v1.16.3 解码异常退出 | 模块 | 移除依赖 |
| [GO-2026-5841](https://pkg.go.dev/vuln/GO-2026-5841) | compress/s2 v1.16.3 读取边界 | 模块 | 移除依赖 |

## 验证记录

- 本机 macOS arm64，Go 1.25.12。go vet、构建、模块整理和 50 轮随机顺序竞态测试通过，语句覆盖率 86.1%。Linux amd64、Windows amd64 交叉编译通过，未在这两个系统上运行服务。
- 单独使用 Go 1.26.12 执行 govulncheck，未报告已知漏洞。该结果不能用于判定 Go 1.25.12 或下游服务的漏洞状态。
- 在本地 Asseto 调度中心、独立 PostgreSQL 和 HTTP 执行器之间验证注册、注销、BEAN 成功和失败、Shell 成功和超时。执行失败的中文原文同时出现在任务日志和调度中心数据库。
- 通过测试模拟回调端不可用和注销失败，确认两者分开处理。未检查生产网络、令牌、线上脚本及负载，未运行 Python、Node.js、PHP、PowerShell 解释器。

### 本地复查

在仓库根目录执行。使用 Bash 运行脚本测试。安装扫描器后确保其可执行文件位于 PATH 中。扫描器需要访问 Go 公告数据库。

```sh
go version
go install golang.org/x/vuln/cmd/govulncheck@v1.11.0
govulncheck ./...
go mod tidy -diff
go vet ./...
go build ./...
go test -race -shuffle=on -count=50 -timeout=90s ./...
go test -coverpkg=./... -coverprofile=coverage.out ./...
go tool cover -func=coverage.out
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build ./...
GOOS=windows GOARCH=amd64 CGO_ENABLED=0 go build ./...
```

重点回归用例见 [请求边界](security_test.go)、[脚本与任务准入](handler/security_test.go)、[脚本生命周期](handler/execute_handler_test.go)、[日志边界](logger/logger_test.go)、[注册地址](executor/executor_test.go) 和 [关闭与回调](lifecycle_test.go)。
