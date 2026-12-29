package handler

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/Silas-Zhu/xxl-job-executor/constants"
	"github.com/Silas-Zhu/xxl-job-executor/logger"
)

func TestScriptPolicy(t *testing.T) {
	t.Setenv("XXL_JOB_LOG_PATH", t.TempDir())
	task := trigger(2)
	task.GlueType = "GLUE_SHELL"
	task.GlueSource = "echo done"
	h := &JobHandler{AllowedScripts: []string{}}
	if h.PutJobToQueue(task) == nil {
		t.Fatal("empty script allowlist must reject all scripts")
	}
	h = &JobHandler{AllowedScripts: []string{"GLUE_SHELL"}, CallbackFunc: func(_, _ int64, err error) {
		if err != nil {
			t.Error(err)
		}
	}}
	if err := h.PutJobToQueue(task); err != nil {
		t.Fatal(err)
	}
	h.workers.Wait()
	task.GlueType = "GLUE_PYTHON"
	if h.PutJobToQueue(task) == nil {
		t.Fatal("script policy granted an unlisted interpreter")
	}
}

func TestCapacityIncludesCanceledJobs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &JobHandler{MaxActiveJobs: 1, MaxPendingJobs: 1}
		started, release := make(chan struct{}), make(chan struct{})
		h.RegisterJob("demo", func(ctx context.Context) error {
			close(started)
			<-release
			return nil
		})
		if err := h.PutJobToQueue(trigger(1)); err != nil {
			t.Fatal(err)
		}
		<-started
		cover := trigger(2)
		cover.ExecutorBlockStrategy = constants.CoverEarly
		if !errors.Is(h.PutJobToQueue(cover), ErrCapacity) || !h.HasRunning(1) {
			t.Fatal("over-capacity replacement was not rejected")
		}
		if err := h.PutJobToQueue(trigger(3)); err != nil {
			t.Fatal(err)
		}
		if !errors.Is(h.PutJobToQueue(trigger(4)), ErrCapacity) {
			t.Fatal("pending limit ignored")
		}
		h.CancelJob(1)
		h.workers.Wait()
		if !errors.Is(h.PutJobToQueue(trigger(5)), ErrCapacity) {
			t.Fatal("detached handler did not retain its slot")
		}
		close(release)
		synctest.Wait()
		if h.active != 0 || h.pending != 0 {
			t.Fatalf("leaked capacity: %d/%d", h.active, h.pending)
		}
	})
}

func TestBusinessFailureDetails(t *testing.T) {
	t.Setenv("XXL_JOB_LOG_PATH", t.TempDir())
	const detail = "订单同步失败，订单号 12345"
	for _, fn := range []JobHandlerFunc{
		func(context.Context) error { return errors.New(detail) },
		func(context.Context) error { panic(detail) },
	} {
		b := &BeanHandler{RunFunc: fn}
		job, err := b.ParseJob(trigger(7))
		if err != nil {
			t.Fatal(err)
		}
		err = b.Execute(1, "BEAN", job)
		if err == nil {
			t.Fatal("lost local execution error")
		}
		cb := newCallback(job.LogId, job.LogDateTime, err)
		lines, log := logger.ReadLog(job.LogDateTime, job.LogId, 1)
		if cb.Code != 500 || cb.Msg != err.Error() || !strings.Contains(cb.Msg, detail) || lines == 0 || !strings.Contains(log, cb.Msg) {
			t.Fatalf("missing execution details: callback=%+v log=%q", cb, log)
		}
	}
}

func TestDefaultAdmissionHasNoBusinessLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		defer close(release)
		h := &JobHandler{}
		h.RegisterJob("demo", func(context.Context) error { <-release; return nil })
		for i := range 65 {
			task := trigger(int64(i + 1))
			task.JobId = int32(i + 1)
			if err := h.PutJobToQueue(task); err != nil {
				t.Fatal(err)
			}
		}
		for i := range 514 {
			if err := h.PutJobToQueue(trigger(int64(i + 100))); err != nil {
				t.Fatal(err)
			}
		}
	})
}
