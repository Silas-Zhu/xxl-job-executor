package xxl

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Silas-Zhu/xxl-job-executor/constants"
	"github.com/Silas-Zhu/xxl-job-executor/option"
	"github.com/Silas-Zhu/xxl-job-executor/transport"
)

type unreadBody struct{ t *testing.T }

func (b unreadBody) Read([]byte) (int, error) {
	b.t.Error("request body read before validation")
	return 0, io.EOF
}

func TestRequestBoundaries(t *testing.T) {
	client := NewXxlClient(option.ClientOptions{AppName: "app", AccessToken: "secret"})
	for _, tc := range []struct {
		extra string
		size  int64
	}{
		{constants.AccessTokenHeader, 0},
		{constants.AppNameHeader, 0},
		{"", 5<<20 + 1},
	} {
		r := httptest.NewRequest(http.MethodPost, "/trigger", unreadBody{t})
		r.Header.Set(constants.AccessTokenHeader, "secret")
		r.Header.Set(constants.AppNameHeader, "app")
		if tc.extra != "" {
			r.Header.Add(tc.extra, r.Header.Get(tc.extra))
		}
		r.ContentLength = tc.size
		w := httptest.NewRecorder()
		client.requestHandler.ServeHTTP(w, r)
		var reply transport.Response
		if err := json.Unmarshal(w.Body.Bytes(), &reply); err != nil || reply.Code != 500 || strings.Contains(w.Body.String(), "secret") || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("unexpected response %s, err=%v", w.Body, err)
		}
	}
	if dispatch(t, client, "/beat", "app", "secret", strings.Repeat(" ", 4097)) != 500 {
		t.Fatal("accepted oversized control body")
	}
}

func TestInvalidSecurityConfiguration(t *testing.T) {
	for _, opts := range []option.ClientOptions{
		{AllowedScripts: []string{"unknown"}},
		{MaxActiveJobs: -1},
		{MaxPendingJobs: -1},
	} {
		opts.AccessToken = "test"
		opts.ServerAddrs = []string{"invalid"}
		client := NewXxlClient(opts)
		if err := client.requestHandler.RegisterExecutor(); err == nil || strings.Contains(err.Error(), "admin") {
			t.Fatalf("configuration validation: %v", err)
		}
	}
}

func TestScriptDefaultsAndExplicitDisable(t *testing.T) {
	t.Setenv("XXL_JOB_LOG_PATH", t.TempDir())
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Write([]byte(`{"code":200}`))
	}))
	defer server.Close()
	opts := option.ClientOptions{ServerAddrs: []string{server.URL}, AccessToken: "test"}
	const body = `{"jobId":1,"logId":22,"logDateTime":123456,"glueType":"GLUE_SHELL","glueSource":"echo ok"}`
	for _, tc := range []struct {
		allowed []string
		want    int
	}{
		{nil, 200}, {[]string{}, 500}, {[]string{"GLUE_PYTHON"}, 500},
	} {
		opts.AllowedScripts = tc.allowed
		client := NewXxlClient(opts)
		if got := dispatch(t, client, "/trigger", "go-executor", "test", body); got != tc.want {
			t.Fatalf("allowed=%#v got=%d", tc.allowed, got)
		}
		if err := client.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("unexpected callbacks %d", calls.Load())
	}
}
