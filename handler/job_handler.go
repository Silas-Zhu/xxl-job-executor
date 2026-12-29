// Package handler 实现任务调度、阻塞策略及 BEAN 与脚本执行。
package handler

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Silas-Zhu/xxl-job-executor/constants"
	"github.com/Silas-Zhu/xxl-job-executor/transport"
)

// JobHandlerFunc 处理单次 BEAN 任务。长任务应响应 ctx 的取消和截止时间。
type JobHandlerFunc func(ctx context.Context) error

// JobRunParam 保存单次触发的参数。交给队列后，调用方不得修改这些字段。
type JobRunParam struct {
	LogId                 int64
	LogDateTime           int64
	JobName               string
	JobTag                string
	InputParam            map[string]any
	ShardIdx              int32
	ShardTotal            int32
	CurrentCancelFunc     context.CancelFunc
	ExecutorBlockStrategy string

	timeout time.Duration
	source  string
}

// JobHandler 按任务 ID 隔离执行队列。CallbackFunc 须在首次使用前设置，公开方法可并发调用。
type JobHandler struct {
	// 以下策略在首次注册或入队前配置，运行期间只读。
	AllowedScripts []string
	MaxActiveJobs  int
	MaxPendingJobs int

	mu           sync.RWMutex
	active       int
	pending      int
	jobMap       map[string]*BeanHandler
	queues       map[int32]*jobQueue
	CallbackFunc func(int64, int64, error)
	closed       bool
	workers      sync.WaitGroup
	activeLogs   sync.Map // logId -> logDateTime，从入队到执行结束或取消排队
}

// BeanJobLength 返回已注册的 BEAN 任务数量。
func (j *JobHandler) BeanJobLength() int {
	j.mu.RLock()
	defer j.mu.RUnlock()
	return len(j.jobMap)
}

// RegisterJob 适用于启动时静态注册。无效注册会触发 panic。
func (j *JobHandler) RegisterJob(name string, fn JobHandlerFunc) {
	if err := j.TryRegisterJob(name, fn); err != nil {
		panic(err)
	}
}

// TryRegisterJob 注册失败时保留原处理函数并返回错误。
func (j *JobHandler) TryRegisterJob(name string, fn JobHandlerFunc) error {
	if strings.TrimSpace(name) == "" || fn == nil {
		return errors.New("job name and handler are required")
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return ErrStopping
	}
	if j.jobMap == nil {
		j.jobMap = make(map[string]*BeanHandler)
	}
	if _, exists := j.jobMap[name]; exists {
		return fmt.Errorf("%w: %q", ErrDuplicateHandler, name)
	}
	j.jobMap[name] = &BeanHandler{RunFunc: fn}
	return nil
}

// HasRunning 报告任务是否正在执行或等待执行。
func (j *JobHandler) HasRunning(jobID int32) bool {
	j.mu.RLock()
	defer j.mu.RUnlock()
	return j.queues[jobID] != nil
}

// 空闲检测只反映当前状态，不为后续触发预留名额。
func (j *JobHandler) checkIdle(jobID int32) error {
	j.mu.RLock()
	defer j.mu.RUnlock()
	if j.closed {
		return ErrStopping
	}
	if j.queues[jobID] != nil {
		return errors.New("job is busy")
	}
	if j.pendingFullLocked() || j.activeFullLocked() {
		return ErrCapacity
	}
	return nil
}

func (j *JobHandler) pendingFullLocked() bool {
	return j.MaxPendingJobs > 0 && j.pending >= j.MaxPendingJobs
}

func (j *JobHandler) activeFullLocked() bool {
	return j.MaxActiveJobs > 0 && j.active >= j.MaxActiveJobs
}

func (j *JobHandler) handlerFor(t *transport.TriggerParam) (contextHandler, error) {
	if t.GlueType != "BEAN" {
		if j.AllowedScripts != nil && !slices.Contains(j.AllowedScripts, t.GlueType) {
			return nil, errors.New("script type is not enabled")
		}
		return &ScriptHandler{}, nil
	}
	j.mu.RLock()
	bean := j.jobMap[t.ExecutorHandler]
	j.mu.RUnlock()
	if bean == nil {
		return nil, fmt.Errorf("unknown BEAN handler %q", t.ExecutorHandler)
	}
	return bean, nil
}

func (j *JobHandler) validateConfig() error {
	if j.MaxActiveJobs < 0 || j.MaxPendingJobs < 0 {
		return errors.New("job limits must not be negative")
	}
	for _, glue := range j.AllowedScripts {
		if _, ok := scripts[glue]; !ok {
			return errors.New("invalid allowed script type")
		}
	}
	return nil
}

func validateTrigger(t *transport.TriggerParam) error {
	if t == nil || t.JobId <= 0 || t.LogId <= 0 || t.LogDateTime <= 0 {
		return errors.New("invalid jobId, logId or logDateTime")
	}
	return nil
}

// PutJobToQueue 只在入队成功时返回 nil。
// 入队、启动和空队列移除共用同一把锁。参数解析、任务执行和回调均在锁外完成。
func (j *JobHandler) PutJobToQueue(t *transport.TriggerParam) error {
	if err := validateTrigger(t); err != nil {
		return err
	}
	h, err := j.handlerFor(t)
	if err != nil {
		return err
	}
	job, err := h.ParseJob(t)
	if err != nil {
		return err
	}

	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return ErrStopping
	}
	if j.pendingFullLocked() {
		return ErrCapacity
	}
	old := j.queues[t.JobId]
	if old != nil {
		if old.ids[t.LogId] {
			return fmt.Errorf("duplicate trigger logId %d", t.LogId)
		}
		if old.matches(t) {
			switch t.ExecutorBlockStrategy {
			case constants.DiscardLater:
				return &ExecutorBlockStrategyErr{msg: "job is busy, trigger discarded"}
			case constants.CoverEarly:
				// 旧消费者负责上报被取消的任务。
			default:
				j.enqueue(old, job)
				return nil
			}
		}
	}
	// 先预留容量，拒绝覆盖请求时不能误杀当前任务。
	if j.activeFullLocked() {
		return ErrCapacity
	}
	if old != nil {
		old.cancel()
	}
	j.active++

	ctx, cancel := context.WithCancel(context.Background())
	q := &jobQueue{
		id:      t.JobId,
		name:    t.ExecutorHandler,
		glue:    t.GlueType,
		version: t.GlueUpdatetime,
		handler: h,
		cancel:  cancel,
		ids:     make(map[int64]bool),
	}
	j.enqueue(q, job)
	if j.queues == nil {
		j.queues = make(map[int32]*jobQueue)
	}
	j.queues[q.id] = q
	j.workers.Go(func() { j.consume(ctx, q) })
	return nil
}

// CancelJob 取消指定任务及其排队记录。返回值表示是否找到活动队列。
func (j *JobHandler) CancelJob(jobID int32) bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	if q := j.queues[jobID]; q != nil {
		q.cancel()
		delete(j.queues, jobID)
		return true
	}
	return false
}

// Stop 禁止注册和入队，取消所有已接收的任务，不等待回调。
func (j *JobHandler) Stop() {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.closed = true
	for _, q := range j.queues {
		q.cancel()
	}
	clear(j.queues)
}
