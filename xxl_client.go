// Package xxl 提供与 XXL-JOB 3.5.0 调度中心通信的 Go 执行器。
package xxl

import (
	"context"
	"errors"
	"log"
	"slices"
	"sync"

	"github.com/Silas-Zhu/xxl-job-executor/admin"
	"github.com/Silas-Zhu/xxl-job-executor/constants"
	"github.com/Silas-Zhu/xxl-job-executor/executor"
	"github.com/Silas-Zhu/xxl-job-executor/handler"
	"github.com/Silas-Zhu/xxl-job-executor/internal/jobctx"
	"github.com/Silas-Zhu/xxl-job-executor/option"
)

// XxlClient 管理一个执行器的注册、任务和监听生命周期。创建后不可复制。
type XxlClient struct {
	executor       *executor.Executor
	requestHandler *handler.RequestProcess

	closeOnce sync.Once
	closed    chan struct{}
	closeErr  error
}

// NewXxlClient 应用默认配置。网络监听和节点注册延迟到 Run。
func NewXxlClient(opts option.ClientOptions) *XxlClient {
	opts.ApplyDefaults()
	exec := executor.NewExecutor(opts.AppName, opts.ClientPort)
	exec.ListenIP, exec.AdvertiseURL = opts.ListenIP, opts.AdvertiseURL
	server := admin.NewAdminServer(opts.ServerAddrs, opts.Timeout, opts.BeatTime, exec)
	server.AccessToken = map[string]string{
		constants.AccessTokenHeader: opts.AccessToken,
		constants.AppNameHeader:     opts.AppName,
	}
	requests := handler.NewRequestProcess(server, &handler.HttpRequestHandler{})
	requests.JobHandler.AllowedScripts = slices.Clone(opts.AllowedScripts)
	requests.JobHandler.MaxActiveJobs = opts.MaxActiveJobs
	requests.JobHandler.MaxPendingJobs = opts.MaxPendingJobs
	exec.SetServer(executor.NewHttpServer(requests))
	return &XxlClient{executor: exec, requestHandler: requests, closed: make(chan struct{})}
}

// GetParam 按名称读取 BEAN 参数，返回值可区分空字符串和缺失的参数。
func GetParam(ctx context.Context, key string) (string, bool) {
	val, ok := jobctx.From(ctx).Input[key].(string)
	return val, ok
}

// GetSharding 返回从 0 开始的分片序号和总数。没有任务上下文时返回 0、0。
func GetSharding(ctx context.Context) (int32, int32) {
	data := jobctx.From(ctx)
	return data.Index, data.Total
}

// Run 绑定端口并注册执行器，阻塞到监听结束或启动失败。
func (c *XxlClient) Run() error {
	return c.executor.RunWithRegistry(c.requestHandler)
}

// ExitApplication 兼容原有退出流程。需要处理关闭错误时使用 Close。
func (c *XxlClient) ExitApplication() {
	if err := c.Close(); err != nil {
		log.Printf("xxl-job: shutdown: %v", err)
	}
}

// Shutdown 停止监听并等待注销和任务回调。ctx 仅限制调用方的等待时间。
// 超时后清理继续，后续可调用 Close 获取最终结果。
func (c *XxlClient) Shutdown(ctx context.Context) error {
	c.closeOnce.Do(func() {
		// 即使 ctx 已到期，返回前也要同步停止新任务入队。
		c.requestHandler.JobHandler.Stop()
		go func() {
			defer close(c.closed)
			c.closeErr = errors.Join(c.executor.Close(), c.requestHandler.Shutdown())
		}()
	})
	select {
	case <-c.closed:
		return c.closeErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close 等待执行器完成关闭，重复调用返回同一次关闭的结果。
func (c *XxlClient) Close() error {
	return c.Shutdown(context.Background())
}

// RegisterJob 在启动时注册任务。名称为空、函数为空或重复注册时会触发 panic。
func (c *XxlClient) RegisterJob(name string, fn handler.JobHandlerFunc) {
	c.requestHandler.RegisterJob(name, fn)
}

// TryRegisterJob 适用于根据配置动态注册任务。注册失败时不会覆盖已有任务。
func (c *XxlClient) TryRegisterJob(name string, fn handler.JobHandlerFunc) error {
	return c.requestHandler.JobHandler.TryRegisterJob(name, fn)
}
