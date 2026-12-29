package handler

import (
	"context"
	"errors"
	"fmt"
	"log"

	"github.com/Silas-Zhu/xxl-job-executor/transport"
)

// 一个队列只对应一个任务版本和一个消费者。pending 和 ids 由 JobHandler.mu 保护。
// 覆盖或终止时取消整个队列的上下文，正在执行的任务也会收到取消信号。
type jobQueue struct {
	id         int32
	name, glue string
	version    int64
	handler    contextHandler
	cancel     context.CancelFunc
	pending    []*JobRunParam
	ids        map[int64]bool
}

func (q *jobQueue) matches(t *transport.TriggerParam) bool {
	if q.glue != t.GlueType {
		return false
	}
	if q.glue == "BEAN" {
		return q.name == t.ExecutorHandler
	}
	return q.version == t.GlueUpdatetime
}

func (j *JobHandler) enqueue(q *jobQueue, job *JobRunParam) {
	// 日志查询可能在排队时发起、任务开始后才读到文件。
	j.activeLogs.Store(job.LogId, job.LogDateTime)
	j.pending++
	q.pending = append(q.pending, job)
	q.ids[job.LogId] = true
}

func (j *JobHandler) consume(ctx context.Context, q *jobQueue) {
	defer q.cancel()
	var detached <-chan error
	j.mu.Lock()
	for len(q.pending) > 0 {
		j.pending--
		job := q.pending[0]
		q.pending[0] = nil
		q.pending = q.pending[1:]
		j.mu.Unlock()

		if err := ctx.Err(); err != nil {
			j.activeLogs.Delete(job.LogId)
			j.notify(job, err)
		} else {
			detached = j.execute(ctx, q, job)
		}

		j.mu.Lock()
		delete(q.ids, job.LogId)
	}
	// 判断空队列和移除必须与入队互斥，不能移除覆盖后新建的队列。
	if j.queues[q.id] == q {
		delete(j.queues, q.id)
	}
	if detached == nil || j.MaxActiveJobs == 0 {
		j.active--
	} else {
		// 被取消的 BEAN 可能不响应 ctx。回调可结束，但执行名额须保留到它退出。
		go func() {
			<-detached
			j.mu.Lock()
			j.active--
			j.mu.Unlock()
		}()
	}
	j.mu.Unlock()
}

func (j *JobHandler) notify(job *JobRunParam, err error) {
	if j.CallbackFunc == nil {
		return
	}
	defer func() {
		if v := recover(); v != nil {
			log.Printf("xxl-job: callback panic for log %d", job.LogId)
		}
	}()
	j.CallbackFunc(job.LogId, job.LogDateTime, err)
}

var (
	errJobExited = errors.New("job exited before returning")
	// 仅执行器自己的超时映射为 502，业务依赖返回的 DeadlineExceeded 仍是任务失败。
	errJobTimeout = fmt.Errorf("executor timeout: %w", context.DeadlineExceeded)
)

func (j *JobHandler) execute(parent context.Context, q *jobQueue, job *JobRunParam) <-chan error {
	ctx, cancel := job.newContext(parent, q.id)
	done := make(chan error, 1)
	go func() {
		// runtime.Goexit 只执行 defer，不能误报成功。
		err := errJobExited
		defer func() {
			// 返回时立即发布结果，写完最后一条日志再关闭通道。
			done <- jobResult(ctx, err)
			logJobFailure(ctx, err)
			j.activeLogs.Delete(job.LogId)
			close(done)
		}()
		err = runJob(ctx, q.handler, q.glue, job)
	}()
	err, returned := waitJobResult(ctx, done)
	if !returned && q.glue != "BEAN" {
		// 脚本由 CommandContext 终止，等进程退出后再回调。
		err, returned = <-done
	}
	cancel()
	if returned {
		<-done // 等待日志写完，避免调度中心收到回调后读到残缺的末行。
		j.notify(job, err)
		return nil
	}
	j.notify(job, err)
	// 超时后继续等待原函数退出，保持串行。终止或覆盖时允许旧函数自行退出。
	select {
	case <-done:
		return nil
	case <-parent.Done():
		return done
	}
}

func jobResult(ctx context.Context, err error) error {
	switch ctx.Err() {
	case context.DeadlineExceeded:
		return errJobTimeout
	case context.Canceled:
		return context.Canceled
	default:
		return err
	}
}

// 返回值中的 bool 表示任务已返回。未返回的 BEAN 可能仍在运行。
func waitJobResult(ctx context.Context, done <-chan error) (error, bool) {
	select {
	case err := <-done:
		return err, true
	case <-ctx.Done():
		// 两个分支都就绪时 select 可能先选中取消，优先取已发布的结果。
		select {
		case err := <-done:
			return err, true
		default:
			return jobResult(ctx, nil), false
		}
	}
}
