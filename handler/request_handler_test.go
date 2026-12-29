package handler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Silas-Zhu/xxl-job-executor/admin"
	"github.com/Silas-Zhu/xxl-job-executor/constants"
	"github.com/Silas-Zhu/xxl-job-executor/logger"
	"github.com/Silas-Zhu/xxl-job-executor/transport"
)

func TestIdleBeatCapacityAndShutdown(t *testing.T) {
	for _, tc := range []struct {
		name            string
		active, pending int
	}{
		{"active", 1, 0},
		{"pending", 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := admin.NewAdminServer(nil, time.Second, time.Second, nil)
			server.AccessToken = map[string]string{constants.AppNameHeader: "demo", constants.AccessTokenHeader: "test"}
			r := NewRequestProcess(server, nil)
			h := r.JobHandler
			h.CallbackFunc = nil
			h.MaxActiveJobs, h.MaxPendingJobs = tc.active, tc.pending
			started, release := make(chan struct{}, 1), make(chan struct{})
			h.RegisterJob("demo", func(ctx context.Context) error {
				started <- struct{}{}
				select {
				case <-release:
				case <-ctx.Done():
				}
				return nil
			})
			defer func() { h.Stop(); h.workers.Wait() }()
			check := func(want int) {
				t.Helper()
				req := httptest.NewRequest(http.MethodPost, "/idleBeat", strings.NewReader(`{"jobId":2}`))
				req.Header.Set(constants.AppNameHeader, "demo")
				req.Header.Set(constants.AccessTokenHeader, "test")
				w := httptest.NewRecorder()
				r.ServeHTTP(w, req)
				var reply transport.Response
				if err := json.Unmarshal(w.Body.Bytes(), &reply); err != nil || int(reply.Code) != want {
					t.Errorf("idleBeat got %s, want %d", w.Body, want)
				}
			}
			if err := h.PutJobToQueue(trigger(1)); err != nil {
				t.Fatal(err)
			}
			<-started
			if tc.pending > 0 {
				check(200)
				if err := h.PutJobToQueue(trigger(2)); err != nil {
					t.Fatal(err)
				}
			}
			check(500)
			close(release)
			h.workers.Wait()
			check(200)
			h.Stop()
			check(500)
		})
	}
}

func TestRollingLog(t *testing.T) {
	t.Setenv("XXL_JOB_LOG_PATH", t.TempDir())
	file, err := logger.OpenLog(123456, 33)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteString("line 1\nline 2\n"); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	h := HttpRequestHandler{}
	result, err := h.Log([]byte(`{"logId":33,"logDateTime":123456,"fromLineNum":2}`))
	if err != nil || result.FromLineNum != 2 || result.ToLineNum != 2 || result.LogContent != "line 2\n" || result.IsEnd {
		t.Fatalf("rolling log %+v, %v", result, err)
	}
	for _, body := range []string{"null", "{", `{"logId":33,"logDateTime":123456,"fromLineNum":0}`} {
		if _, err := h.Log([]byte(body)); err == nil {
			t.Fatalf("malformed log query accepted: %s", body)
		}
	}
}

func TestLogBeforeFirstWriteAndPaging(t *testing.T) {
	t.Setenv("XXL_JOB_LOG_PATH", t.TempDir())
	h := HttpRequestHandler{}
	req := []byte(`{"logId":42,"logDateTime":123456,"fromLineNum":1}`)
	missing, err := h.Log(req)
	if err != nil || missing.IsEnd || missing.ToLineNum != 0 {
		t.Fatalf("poll stopped before first write: %+v, %v", missing, err)
	}
	file, err := logger.OpenLog(123456, 42)
	if err != nil {
		t.Fatal(err)
	}
	first := strings.Repeat("a", (1<<20)+1) + "\n"
	_, writeErr := file.WriteString(first + "next\n")
	if err := errors.Join(writeErr, file.Close()); err != nil {
		t.Fatal(err)
	}
	page, err := h.Log(req)
	if err != nil || page.ToLineNum != 1 || page.LogContent != first+"[xxl-job: more log lines available from 2]\n" || page.IsEnd {
		t.Fatalf("first page split a line or lost its cursor: %v", err)
	}
	page, err = h.Log([]byte(`{"logId":42,"logDateTime":123456,"fromLineNum":2}`))
	if err != nil || page.ToLineNum != 2 || page.LogContent != "next\n" {
		t.Fatalf("bad second page: %+v, %v", page, err)
	}
}

func TestRollingLogWaitsForCompleteLine(t *testing.T) {
	t.Setenv("XXL_JOB_LOG_PATH", t.TempDir())
	server := admin.NewAdminServer(nil, time.Second, time.Second, nil)
	server.AccessToken = map[string]string{constants.AppNameHeader: "demo", constants.AccessTokenHeader: "test"}
	r := NewRequestProcess(server, nil)
	h := r.JobHandler
	h.CallbackFunc = nil
	started, release := make(chan struct{}), make(chan struct{})
	h.RegisterJob("demo", func(ctx context.Context) error {
		close(started)
		select {
		case <-release:
		case <-ctx.Done():
		}
		return nil
	})
	defer func() { h.Stop(); h.workers.Wait() }()
	job := trigger(33)
	if err := h.PutJobToQueue(job); err != nil {
		t.Fatal(err)
	}
	<-started
	appendLog := func(text string) {
		t.Helper()
		file, err := logger.OpenLog(job.LogDateTime, job.LogId)
		if err != nil {
			t.Fatal(err)
		}
		_, err = file.WriteString(text)
		if err := errors.Join(err, file.Close()); err != nil {
			t.Fatal(err)
		}
	}
	from := int32(1)
	check := func(to int32, want string) {
		t.Helper()
		body := fmt.Sprintf(`{"logId":33,"logDateTime":123456,"fromLineNum":%d}`, from)
		req := httptest.NewRequest(http.MethodPost, "/log", strings.NewReader(body))
		req.Header.Set(constants.AppNameHeader, "demo")
		req.Header.Set(constants.AccessTokenHeader, "test")
		data, err := r.dispatch(httptest.NewRecorder(), req)
		if err != nil {
			t.Fatal(err)
		}
		page := data.(*logger.LogResult)
		if page.ToLineNum != to || page.LogContent != want {
			t.Fatalf("from %d: got to=%d, bytes=%d, want to=%d, bytes=%d", from, page.ToLineNum, len(page.LogContent), to, len(want))
		}
		if to >= from {
			from = to + 1
		}
	}
	appendLog("part")
	check(0, "")
	appendLog("2\nnext\n" + strings.Repeat("x", 8192))
	check(2, "part2\nnext\n")
	check(0, "")
	close(release)
	h.workers.Wait()
	check(3, strings.Repeat("x", 8192))
	check(0, "")
}

func TestTypedNilErrorStillSendsOneCallback(t *testing.T) {
	t.Setenv("XXL_JOB_LOG_PATH", t.TempDir())
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		calls.Add(1)
		var body transport.CallbackRequest
		if err := json.NewDecoder(req.Body).Decode(&body); err != nil || len(body.CallbackList) != 1 {
			t.Errorf("invalid callback: %v", err)
			return
		}
		item := body.CallbackList[0]
		if item.LogId != 42 || item.Code != 500 || item.Msg == "" || item.Msg == "<nil>" {
			t.Errorf("unexpected callback: %+v", item)
		}
		w.Write([]byte(`{"code":200}`))
	}))
	defer server.Close()
	r := NewRequestProcess(admin.NewAdminServer([]string{server.URL}, time.Second, time.Second, nil), nil)
	r.RegisterJob("demo", func(context.Context) error {
		var err *os.PathError
		return err
	})
	if err := r.JobHandler.PutJobToQueue(trigger(42)); err != nil {
		t.Fatal(err)
	}
	r.JobHandler.workers.Wait()
	if calls.Load() != 1 {
		t.Fatalf("got %d callbacks", calls.Load())
	}
}

func TestQueuedJobLogWithholdsPartialLine(t *testing.T) {
	t.Setenv("XXL_JOB_LOG_PATH", t.TempDir())
	h := &JobHandler{}
	started := make(chan struct{})
	h.RegisterJob("demo", func(ctx context.Context) error {
		close(started)
		<-ctx.Done()
		return nil
	})
	defer func() { h.Stop(); h.workers.Wait() }()
	if err := h.PutJobToQueue(trigger(1)); err != nil {
		t.Fatal(err)
	}
	<-started
	if err := h.PutJobToQueue(trigger(2)); err != nil {
		t.Fatal(err)
	}
	// 用预写的半行模拟查询选定读取方式后、打开文件前任务开始写日志。
	file, err := logger.OpenLog(123456, 2)
	if err != nil {
		t.Fatal(err)
	}
	_, err = file.WriteString("part")
	if err := errors.Join(err, file.Close()); err != nil {
		t.Fatal(err)
	}
	read := func() string {
		t.Helper()
		page, err := (HttpRequestHandler{}).log([]byte(`{"logId":2,"logDateTime":123456,"fromLineNum":1}`), h)
		if err != nil {
			t.Fatal(err)
		}
		return page.LogContent
	}
	if got := read(); got != "" {
		t.Errorf("queued log advanced too early: %q", got)
	}
	h.CancelJob(1)
	h.workers.Wait()
	if got := read(); got != "part" {
		t.Errorf("canceled log remained active: %q", got)
	}
}
