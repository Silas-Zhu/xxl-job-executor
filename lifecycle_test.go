package xxl

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Silas-Zhu/xxl-job-executor/admin"
	"github.com/Silas-Zhu/xxl-job-executor/handler"
	"github.com/Silas-Zhu/xxl-job-executor/logger"
	"github.com/Silas-Zhu/xxl-job-executor/option"
	"github.com/Silas-Zhu/xxl-job-executor/transport"
)

func TestShutdownDeadlineAndUnregisterFailure(t *testing.T) {
	var removals atomic.Int32
	started := make(chan struct{})
	unblock := make(chan struct{})
	release := sync.OnceFunc(func() { close(unblock) })
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/registryRemove" {
			if removals.Add(1) == 1 {
				close(started)
			}
			<-unblock
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Write([]byte(`{"code":200}`))
	}))
	defer server.Close()
	defer release()
	client := NewXxlClient(option.ClientOptions{AppName: "sample", AccessToken: "test", ServerAddrs: []string{server.URL}})
	if err := client.requestHandler.RegisterExecutor(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if err := client.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdown: %v", err)
	}
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("unregister was abandoned")
	}
	release()
	for range 2 {
		var adminErr *admin.ResponseError
		if err := client.Close(); !errors.As(err, &adminErr) || adminErr.StatusCode != 503 {
			t.Fatalf("close: %v", err)
		}
	}
	if removals.Load() != 1 {
		t.Fatalf("unregistered %d times", removals.Load())
	}
}

func TestTryRegisterJob(t *testing.T) {
	client := NewXxlClient(option.ClientOptions{})
	fn := func(context.Context) error { return nil }
	if client.TryRegisterJob(" ", fn) == nil || client.TryRegisterJob("demo", nil) == nil {
		t.Fatal("invalid job accepted")
	}
	if err := client.TryRegisterJob("demo", fn); err != nil {
		t.Fatal(err)
	}
	if err := client.TryRegisterJob("demo", fn); !errors.Is(err, handler.ErrDuplicateHandler) {
		t.Fatalf("duplicate: %v", err)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	if err := client.TryRegisterJob("another", fn); !errors.Is(err, handler.ErrStopping) {
		t.Fatalf("after shutdown: %v", err)
	}
}

func TestTaskContextAndLogging(t *testing.T) {
	t.Setenv("XXL_JOB_LOG_PATH", t.TempDir())
	bean := handler.BeanHandler{RunFunc: func(ctx context.Context) error {
		ctx = context.WithValue(ctx, "jobParam", map[string]map[string]any{"inputParam": {"mode": "override"}})
		if v, ok := GetParam(ctx, "mode"); !ok || v != "override" {
			t.Errorf("param=%q ok=%t", v, ok)
		}
		if i, n := GetSharding(ctx); i != 1 || n != 2 {
			t.Errorf("shard=%d/%d", i, n)
		}
		return logger.Write(ctx, "job completed")
	}}
	job, err := bean.ParseJob(&transport.TriggerParam{LogId: 42, LogDateTime: 123456, ExecutorParams: "mode=x", BroadcastIndex: 1, BroadcastTotal: 2})
	if err != nil {
		t.Fatal(err)
	}
	if err := bean.Execute(1, "BEAN", job); err != nil {
		t.Fatal(err)
	}
	if n, _ := logger.ReadLog(123456, 42, 1); n != 1 {
		t.Fatalf("log lines %d", n)
	}
}

func TestShutdownReportsOnlyUnregisterFailure(t *testing.T) {
	const count = 12
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/callback":
			attempts.Add(1)
			w.Write([]byte(`{"code":500}`))
		case "/api/registryRemove":
			w.WriteHeader(http.StatusServiceUnavailable)
		default:
			w.Write([]byte(`{"code":200}`))
		}
	}))
	defer server.Close()
	client := NewXxlClient(option.ClientOptions{ServerAddrs: []string{server.URL}, AccessToken: "test"})
	if err := client.requestHandler.RegisterExecutor(); err != nil {
		t.Fatal(err)
	}
	client.RegisterJob("demo", func(context.Context) error { return nil })
	for i := 1; i <= count; i++ {
		body := fmt.Sprintf(`{"jobId":%d,"logId":%d,"logDateTime":123456,"glueType":"BEAN","executorHandler":"demo"}`, i, i)
		if code := dispatch(t, client, "/trigger", "go-executor", "test", body); code != 200 {
			t.Fatalf("trigger %d rejected with %d", i, code)
		}
	}
	for range 2 {
		err := client.Close()
		var removal *admin.ResponseError
		if !errors.As(err, &removal) || removal.StatusCode != 503 || strings.Contains(err.Error(), "callback") {
			t.Fatalf("expected only unregister error: %v", err)
		}
	}
	if attempts.Load() != count {
		t.Fatalf("got %d callbacks", attempts.Load())
	}
}

func TestCanceledShutdownRejectsNewWork(t *testing.T) {
	client := NewXxlClient(option.ClientOptions{AccessToken: "test"})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := client.Shutdown(ctx); err != nil && !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := client.TryRegisterJob("late", func(context.Context) error { return nil }); !errors.Is(err, handler.ErrStopping) {
		t.Fatalf("registration after shutdown: %v", err)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestFailedCallbackDoesNotFailShutdown(t *testing.T) {
	t.Setenv("XXL_JOB_LOG_PATH", t.TempDir())
	const detail = "账单更新失败：状态不匹配"
	var attempts atomic.Int32
	started := make(chan struct{})
	finish := make(chan struct{})
	release := sync.OnceFunc(func() { close(finish) })
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/callback" {
			t.Errorf("unexpected request %q", r.URL.Path)
			return
		}
		var body transport.CallbackRequest
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body.CallbackList) != 1 {
			t.Errorf("invalid callback: %v", err)
			return
		}
		item := body.CallbackList[0]
		if item.LogId != 25 || item.Code != 500 || item.Msg != detail {
			t.Errorf("callback: %+v", item)
		}
		if attempts.Add(1) == 1 {
			close(started)
		}
		<-finish
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	defer release()
	client := NewXxlClient(option.ClientOptions{ServerAddrs: []string{server.URL}, AccessToken: "test"})
	client.RegisterJob("demo", func(context.Context) error { return errors.New(detail) })
	body := `{"jobId":1,"logId":25,"logDateTime":123456,"glueType":"BEAN","executorHandler":"demo"}`
	if code := dispatch(t, client, "/trigger", "go-executor", "test", body); code != 200 {
		t.Fatalf("trigger code %d", code)
	}
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("callback not sent")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if err := client.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdown did not wait for callback: %v", err)
	}
	release()
	for range 2 {
		if err := client.Close(); err != nil {
			t.Fatalf("failed callback leaked into close: %v", err)
		}
	}
	if attempts.Load() != 1 {
		t.Fatalf("attempts=%d", attempts.Load())
	}
}
