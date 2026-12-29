package xxl

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Silas-Zhu/xxl-job-executor/admin"
	"github.com/Silas-Zhu/xxl-job-executor/option"
	"github.com/Silas-Zhu/xxl-job-executor/transport"
)

func TestRegistrationProtocol(t *testing.T) {
	var registrations atomic.Int32
	var removed atomic.Bool
	renewed := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body transport.RegistryParam
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		if r.Method != http.MethodPost || body.RegistryGroup != "EXECUTOR" || body.RegistryKey != "sample" ||
			!strings.HasSuffix(body.RegistryValue, ":18081/") || r.Header.Get("XXL-JOB-APPNAME") != body.RegistryKey ||
			r.Header.Get("XXL-JOB-ACCESS-TOKEN") != "test" {
			t.Errorf("invalid registration on %s: %+v", r.URL.Path, body)
		}
		switch r.URL.Path {
		case "/xxl-job-admin/api/registry":
			if removed.Load() {
				t.Error("heartbeat continued after deregistration")
			}
			if registrations.Add(1) == 2 {
				close(renewed)
			}
		case "/xxl-job-admin/api/registryRemove":
			removed.Store(true)
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
		}
		w.Write([]byte(`{"code":200}`))
	}))
	defer server.Close()
	const interval = 50 * time.Millisecond
	client := NewXxlClient(option.ClientOptions{
		ServerAddrs: []string{server.URL + "/xxl-job-admin/"}, AppName: "sample",
		AccessToken: "test", ClientPort: 18081, BeatTime: interval,
	})
	if err := client.requestHandler.RegisterExecutor(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-renewed:
	case <-time.After(3 * time.Second):
		client.ExitApplication()
		t.Fatal("missing heartbeat")
	}
	client.ExitApplication()
	if !removed.Load() {
		t.Fatal("missing deregistration")
	}
	time.Sleep(2 * interval)
}

func dispatch(t *testing.T, client *XxlClient, path, app, token, body string) int {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	req.Header.Set("XXL-JOB-APPNAME", app)
	req.Header.Set("XXL-JOB-ACCESS-TOKEN", token)
	w := httptest.NewRecorder()
	client.requestHandler.ServeHTTP(w, req)
	var reply transport.Response
	if err := json.Unmarshal(w.Body.Bytes(), &reply); err != nil {
		t.Fatal(err)
	}
	return int(reply.Code)
}

func TestExecutorAuth(t *testing.T) {
	client := NewXxlClient(option.ClientOptions{AppName: "sample", AccessToken: "test"})
	for _, tc := range []struct {
		path, app, token string
		want             int
	}{
		{"/beat", "sample", "test", 200},
		{"/beat", "", "test", 500},
		{"/beat", "other", "test", 500},
		{"/beat", "sample", "", 500},
		{"/beat", "sample", "wrong", 500},
		{"/run", "sample", "test", 500},
		{"/trigger", "sample", "test", 500}, // null must not enqueue a job
	} {
		if got := dispatch(t, client, tc.path, tc.app, tc.token, "null"); got != tc.want {
			t.Errorf("%s app=%q: got %d, want %d", tc.path, tc.app, got, tc.want)
		}
	}
}

func TestTriggerAndCallback35(t *testing.T) {
	callbacks := make(chan []map[string]any, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.Path != "/xxl-job-admin/api/callback" || r.Header.Get("XXL-JOB-APPNAME") != "sample" || r.Header.Get("XXL-JOB-ACCESS-TOKEN") != "test" {
			t.Error("invalid callback route or credentials")
		}
		var body struct {
			List []map[string]any `json:"callbackList"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		callbacks <- body.List
		w.Write([]byte(`{"code":200}`))
	}))
	defer server.Close()
	client := NewXxlClient(option.ClientOptions{ServerAddrs: []string{server.URL + "/xxl-job-admin/"}, AppName: "sample", AccessToken: "test"})
	client.RegisterJob("demo", func(ctx context.Context) error {
		if i, n := GetSharding(ctx); i != 1 || n != 2 {
			t.Errorf("unexpected shard %d/%d", i, n)
		}
		if v, ok := GetParam(ctx, "mode"); !ok || v != "test" {
			t.Error("missing task parameter")
		}
		return nil
	})
	body := `{"jobId":1,"executorHandler":"demo","executorParams":"mode=test","glueType":"BEAN","logId":11,"logDateTime":123456,"broadcastIndex":1,"broadcastTotal":2}`
	if got := dispatch(t, client, "/trigger", "sample", "test", body); got != 200 {
		t.Fatalf("trigger returned %d", got)
	}
	select {
	case items := <-callbacks:
		if len(items) != 1 || items[0]["logId"] != float64(11) || items[0]["logDateTime"] != float64(123456) || items[0]["handleCode"] != float64(200) || items[0]["logDateTim"] != nil {
			t.Fatalf("unexpected callback: %v", items)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("missing callback")
	}
}

func TestLogTimestamp35(t *testing.T) {
	var request transport.LogRequest
	if err := json.Unmarshal([]byte(`{"logDateTime":123456}`), &request); err != nil || request.LogDateTim != 123456 {
		t.Fatal("logDateTime was not decoded")
	}
}

func TestRejectionAndKill(t *testing.T) {
	t.Setenv("XXL_JOB_LOG_PATH", t.TempDir())
	callbacks := make(chan transport.HandleCallbackParam, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body transport.CallbackRequest
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body.CallbackList) != 1 {
			t.Errorf("invalid callback %v %v", body, err)
			return
		}
		callbacks <- *body.CallbackList[0]
		w.Write([]byte(`{"code":200}`))
	}))
	defer server.Close()
	client := NewXxlClient(option.ClientOptions{ServerAddrs: []string{server.URL}, AppName: "sample", AccessToken: "test"})
	defer client.Close()
	started := make(chan struct{})
	client.RegisterJob("blocked", func(ctx context.Context) error {
		close(started)
		<-ctx.Done()
		return nil
	})
	check := func(path, body string, want int) {
		t.Helper()
		if got := dispatch(t, client, path, "sample", "test", body); got != want {
			t.Fatalf("%s %s got %d want %d", path, body, got, want)
		}
	}
	task := `{"jobId":1,"logId":42,"logDateTime":123456,"glueType":"BEAN","executorHandler":"blocked"}`
	id := `{"jobId":1}`
	check("/trigger", strings.Replace(task, "blocked", "missing", 1), 500)
	check("/trigger", strings.Replace(task, "BEAN", "invalid", 1), 500)
	check("/kill", "null", 500)
	check("/idleBeat", "{}", 500)
	check("/idleBeat", id, 200)
	check("/trigger", task, 200)
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("job did not start")
	}
	check("/idleBeat", id, 500)
	check("/trigger", task, 500)
	check("/trigger", strings.Replace(task, `"logId":42`, `"logId":43,"executorBlockStrategy":"DISCARD_LATER"`, 1), 500)
	check("/kill", id, 200)
	check("/idleBeat", id, 200)
	client.ExitApplication()
	if len(callbacks) != 1 {
		t.Fatalf("got %d callbacks", len(callbacks))
	}
	if item := <-callbacks; item.Code != 500 || item.LogId != 42 {
		t.Fatalf("unexpected callback %+v", item)
	}
}

func TestClientStartupFailure(t *testing.T) {
	var registered atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		registered.Add(1)
		w.Write([]byte(`{"code":500}`))
	}))
	defer server.Close()
	ln, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	opts := option.ClientOptions{ServerAddrs: []string{server.URL}, AccessToken: "test", ClientPort: port}
	client := NewXxlClient(opts)
	if err := client.Run(); err == nil || registered.Load() != 0 {
		t.Fatal("registered despite busy port")
	}
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	client.executor.Port = 0
	var rejected *admin.ResponseError
	if err := client.Run(); !errors.As(err, &rejected) || rejected.Code != 500 || registered.Load() != 1 {
		t.Fatalf("registration failure: requests=%d, err=%v", registered.Load(), err)
	}
	for range 2 {
		if err := client.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestLegacyContext(t *testing.T) {
	for i, input := range []any{"bad", map[string]map[string]any{"inputParam": {"name": 3}}, map[string]map[string]any{"inputParam": {"name": "ok"}}} {
		ctx := context.WithValue(t.Context(), "jobParam", input)
		name, ok := GetParam(ctx, "name")
		if ok != (i == 2) || ok && name != "ok" {
			t.Fatalf("unexpected value %q", name)
		}
		if i, n := GetSharding(ctx); i != 0 || n != 0 {
			t.Fatal("unexpected shard")
		}
	}
}

func TestClientRunAndClose(t *testing.T) {
	registered := make(chan string, 1)
	var removed atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/registry":
			var req transport.RegistryParam
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Error(err)
				return
			}
			addr, err := url.Parse(req.RegistryValue)
			if err != nil || addr.Port() == "" || addr.Port() == "0" {
				t.Errorf("bad registration address %q", req.RegistryValue)
				return
			}
			select {
			case registered <- addr.Port():
			default:
			}
		case "/api/registryRemove":
			removed.Add(1)
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
		}
		w.Write([]byte(`{"code":200}`))
	}))
	defer server.Close()
	client := NewXxlClient(option.ClientOptions{AppName: "sample", ServerAddrs: []string{server.URL}, AccessToken: "token"})
	client.executor.Port = 0
	var port string
	defer client.Close()
	done := make(chan error, 1)
	go func() { done <- client.Run() }()
	select {
	case port = <-registered:
	case err := <-done:
		t.Fatalf("startup: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("missing registration")
	}
	// 保持同一条连接，确认关闭执行器时已经接入的连接也会断开。
	conn, err := net.DialTimeout("tcp", "127.0.0.1:"+port, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := fmt.Fprint(conn, "POST /beat HTTP/1.1\r\nHost: localhost\r\nXXL-JOB-APPNAME: sample\r\nXXL-JOB-ACCESS-TOKEN: token\r\nContent-Length: 0\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(conn)
	resp, err := http.ReadResponse(reader, nil)
	if err != nil {
		t.Fatal(err)
	}
	var reply transport.Response
	err = json.NewDecoder(resp.Body).Decode(&reply)
	if err := errors.Join(err, resp.Body.Close()); err != nil || resp.Close || reply.Code != 200 {
		t.Fatalf("heartbeat: %+v %v", reply, err)
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			if err := client.Close(); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if _, err := reader.ReadByte(); !errors.Is(err, io.EOF) {
		t.Fatalf("keep-alive connection not closed: %v", err)
	}
	select {
	case err := <-done:
		if err != nil || removed.Load() != 1 {
			t.Fatalf("exit %v, removals %d", err, removed.Load())
		}
	case <-time.After(3 * time.Second):
		t.Fatal("shutdown stalled")
	}
}
