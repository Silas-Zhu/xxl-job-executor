package handler

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Silas-Zhu/xxl-job-executor/constants"
	"github.com/Silas-Zhu/xxl-job-executor/logger"
	"github.com/Silas-Zhu/xxl-job-executor/transport"
)

func trigger(logID int64) *transport.TriggerParam {
	return &transport.TriggerParam{JobId: 1, LogId: logID, LogDateTime: 123456, GlueType: "BEAN", ExecutorHandler: "demo", ExecutorBlockStrategy: constants.SerialExecution}
}

func TestConcurrentEnqueue(t *testing.T) {
	const count = 256
	var active atomic.Int32
	results := make(chan int64, count)
	h := &JobHandler{CallbackFunc: func(id, _ int64, err error) {
		if err != nil {
			t.Errorf("job %d: %v", id, err)
		}
		results <- id
	}}
	h.RegisterJob("demo", func(ctx context.Context) error {
		if active.Add(1) != 1 {
			t.Error("concurrent serial jobs")
		}
		active.Add(-1)
		return nil
	})
	var wg sync.WaitGroup
	for i := range count {
		wg.Go(func() {
			if err := h.PutJobToQueue(trigger(int64(i + 1))); err != nil {
				t.Error(err)
			}
			h.HasRunning(1)
		})
	}
	wg.Wait()
	h.workers.Wait()
	close(results)
	seen := map[int64]bool{}
	for id := range results {
		if seen[id] {
			t.Errorf("duplicate callback %d", id)
		}
		seen[id] = true
	}
	if len(seen) != count || h.HasRunning(1) {
		t.Fatalf("received %d callbacks, busy=%t", len(seen), h.HasRunning(1))
	}
}

func TestQueueStrategies(t *testing.T) {
	for _, mode := range []string{"kill", "cover", "change", "exit"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				started := make(chan struct{})
				var calls atomic.Int32
				var mu sync.Mutex
				results := map[int64]error{}
				h := &JobHandler{CallbackFunc: func(id, _ int64, err error) {
					mu.Lock()
					defer mu.Unlock()
					if _, exists := results[id]; exists {
						t.Errorf("duplicate callback %d", id)
					}
					results[id] = err
				}}
				h.RegisterJob("demo", func(ctx context.Context) error {
					if calls.Add(1) == 1 {
						close(started)
						<-ctx.Done()
					}
					return nil
				})
				h.RegisterJob("other", func(context.Context) error { return nil })
				add := func(tr *transport.TriggerParam) {
					t.Helper()
					if err := h.PutJobToQueue(tr); err != nil {
						t.Fatal(err)
					}
				}
				add(trigger(1))
				<-started
				add(trigger(2))
				discard := trigger(3)
				discard.ExecutorBlockStrategy = constants.DiscardLater
				for _, tr := range []*transport.TriggerParam{trigger(1), trigger(2), discard} {
					if h.PutJobToQueue(tr) == nil {
						t.Fatal("duplicate or discarded trigger accepted")
					}
				}
				bad := trigger(4)
				bad.ExecutorHandler = "unknown"
				if h.PutJobToQueue(bad) == nil || !h.HasRunning(1) {
					t.Fatal("invalid handler replaced active job")
				}
				next := trigger(5)
				switch mode {
				case "kill":
					h.CancelJob(1)
					add(next)
				case "exit":
					h.Stop()
					if h.PutJobToQueue(next) == nil {
						t.Fatal("accepted job during shutdown")
					}
				case "cover":
					next.ExecutorBlockStrategy = constants.CoverEarly
					add(next)
				case "change":
					next.ExecutorHandler = "other"
					add(next)
				}
				synctest.Wait()
				if !errors.Is(results[1], context.Canceled) || !errors.Is(results[2], context.Canceled) || h.HasRunning(1) {
					t.Fatalf("cancellation results: %v", results)
				}
				wantCallbacks := 3
				wantCalls := int32(2)
				if mode == "exit" {
					wantCallbacks = 2
				}
				if mode == "exit" || mode == "change" {
					wantCalls = 1
				}
				if len(results) != wantCallbacks || results[5] != nil || calls.Load() != wantCalls {
					t.Fatalf("unexpected callbacks %v, demo calls %d", results, calls.Load())
				}
			})
		})
	}
}

func TestTimeoutPreservesSerialExecution(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var results []error
		h := &JobHandler{CallbackFunc: func(_, _ int64, err error) { results = append(results, err) }}
		release := make(chan struct{})
		calls := 0
		h.RegisterJob("demo", func(ctx context.Context) error {
			calls++
			if calls == 1 {
				<-release
			}
			return nil
		})
		for _, id := range []int64{1, 2} {
			tr := trigger(id)
			tr.ExecutorTimeout = 1
			if err := h.PutJobToQueue(tr); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if len(results) != 1 || !errors.Is(results[0], context.DeadlineExceeded) || calls != 1 {
			t.Fatalf("timeout results %v, calls %d", results, calls)
		}
		close(release)
		synctest.Wait()
		if len(results) != 2 || results[1] != nil || calls != 2 || h.HasRunning(1) {
			t.Fatalf("serial execution results %v, calls %d", results, calls)
		}
	})
}

func TestWorkerSurvivesCallbackPanic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var ids []int64
		h := &JobHandler{CallbackFunc: func(id, _ int64, err error) {
			ids = append(ids, id)
			if id == 1 {
				panic("test callback")
			}
			if err != nil {
				t.Error(err)
			}
		}}
		start := make(chan struct{})
		h.RegisterJob("demo", func(context.Context) error { <-start; return nil })
		for _, id := range []int64{1, 2} {
			if err := h.PutJobToQueue(trigger(id)); err != nil {
				t.Fatal(err)
			}
		}
		close(start)
		h.workers.Wait()
		if len(ids) != 2 || ids[0] != 1 || ids[1] != 2 || h.HasRunning(1) {
			t.Fatalf("unexpected callbacks %v", ids)
		}
	})
}

func TestWorkerSurvivesGoexit(t *testing.T) {
	t.Setenv("XXL_JOB_LOG_PATH", t.TempDir())
	results := make(chan error, 2)
	h := &JobHandler{CallbackFunc: func(_, _ int64, err error) { results <- err }}
	var first atomic.Bool
	h.RegisterJob("demo", func(context.Context) error {
		if !first.Swap(true) {
			runtime.Goexit()
		}
		return nil
	})
	for _, id := range []int64{1, 2} {
		if err := h.PutJobToQueue(trigger(id)); err != nil {
			t.Fatal(err)
		}
	}
	h.workers.Wait()
	if len(results) != 2 || !errors.Is(<-results, errJobExited) || <-results != nil {
		t.Fatal("expected a failed exit followed by a successful task")
	}
}

func TestCallbackTimeoutClassification(t *testing.T) {
	t.Setenv("XXL_JOB_LOG_PATH", t.TempDir())
	synctest.Test(t, func(t *testing.T) {
		var codes []int32
		h := &JobHandler{CallbackFunc: func(id, ts int64, err error) {
			codes = append(codes, newCallback(id, ts, err).Code)
		}}
		h.RegisterJob("demo", func(ctx context.Context) error {
			if _, timed := ctx.Deadline(); timed {
				<-ctx.Done()
				return ctx.Err()
			}
			return fmt.Errorf("database: %w", context.DeadlineExceeded)
		})
		for i := range 2 {
			tr := trigger(int64(i + 1))
			tr.ExecutorTimeout = int32(i)
			if err := h.PutJobToQueue(tr); err != nil {
				t.Fatal(err)
			}
		}
		h.workers.Wait()
		if !slices.Equal(codes, []int32{500, 502}) {
			t.Fatalf("callback codes %v", codes)
		}
	})
}

func TestInvalidTriggerDoesNotStartQueue(t *testing.T) {
	h := &JobHandler{}
	h.RegisterJob("demo", func(context.Context) error { t.Error("invalid trigger executed"); return nil })
	for _, tr := range []*transport.TriggerParam{nil, trigger(0), trigger(-1)} {
		if h.PutJobToQueue(tr) == nil {
			t.Fatal("accepted a trigger without a usable log ID")
		}
	}
	if h.HasRunning(1) || h.CancelJob(1) {
		t.Fatal("invalid trigger created a queue")
	}
}

func TestCompletedResultSurvivesLateCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		businessErr := errors.New("business error")
		for _, result := range []error{nil, businessErr} {
			for _, timeout := range []bool{false, true} {
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				// 模拟执行协程已经发布结果，消费者恢复时取消和完成同时就绪。
				done := make(chan error, 1)
				done <- jobResult(ctx, result)
				close(done)
				if timeout {
					time.Sleep(2 * time.Second)
				}
				cancel()
				if got, returned := waitJobResult(ctx, done); !returned || got != result {
					t.Errorf("after %v: completed job returned %v, want %v", ctx.Err(), got, result)
				}
			}
		}
	})
}

type slowJobError struct{}

func (slowJobError) Error() string {
	time.Sleep(2 * time.Second)
	return "business failure"
}

func TestSlowFailureLogDoesNotChangeResult(t *testing.T) {
	t.Setenv("XXL_JOB_LOG_PATH", t.TempDir())
	synctest.Test(t, func(t *testing.T) {
		var code int32
		var message string
		h := &JobHandler{CallbackFunc: func(id, ts int64, err error) {
			cb := newCallback(id, ts, err)
			code, message = cb.Code, cb.Msg
		}}
		h.RegisterJob("demo", func(context.Context) error {
			file, err := logger.OpenLog(123456, 1)
			if err != nil {
				return err
			}
			_, err = file.WriteString("part")
			if err := errors.Join(err, file.Close()); err != nil {
				return err
			}
			return slowJobError{}
		})
		task := trigger(1)
		task.ExecutorTimeout = 1
		if err := h.PutJobToQueue(task); err != nil {
			t.Fatal(err)
		}
		// 错误格式化尚未结束，失败日志还会追加到当前行。
		synctest.Wait()
		page, err := (HttpRequestHandler{}).log([]byte(`{"logId":1,"logDateTime":123456,"fromLineNum":1}`), h)
		if err != nil || page.ToLineNum != 0 || page.LogContent != "" {
			t.Errorf("unfinished log returned before failure was written: %+v, %v", page, err)
		}
		h.workers.Wait()
		if code != 500 || message != "business failure" {
			t.Fatalf("got %d %q", code, message)
		}
		if n, content := logger.ReadLog(task.LogDateTime, task.LogId, 1); n != 1 || !strings.HasPrefix(content, "part") || !strings.Contains(content, message) {
			t.Fatalf("missing failure log: %q", content)
		}
	})
}
