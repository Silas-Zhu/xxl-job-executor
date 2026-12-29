package admin

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Silas-Zhu/xxl-job-executor/transport"
)

func TestAdminErrors(t *testing.T) {
	const secret = "test-secret-in-body"
	business := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte(`{"code":500,"msg":"Access denied.","data":"test-secret-in-body"}`))
	}))
	defer business.Close()
	unavailable := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, secret, http.StatusServiceUnavailable)
	}))
	defer unavailable.Close()
	for _, tc := range []struct {
		server             string
		wantHTTP, wantCode int
	}{
		{business.URL, 200, 500},
		{unavailable.URL, 503, 0},
	} {
		s := NewAdminServer([]string{tc.server}, time.Second, time.Second, nil)
		err := s.request("registry", nil)
		var responseErr *ResponseError
		if !errors.As(err, &responseErr) || responseErr.StatusCode != tc.wantHTTP || responseErr.Code != tc.wantCode {
			t.Fatalf("unexpected error: %v", err)
		}
	}
	s := NewAdminServer([]string{business.URL, unavailable.URL}, time.Second, time.Second, nil)
	err := s.request("registry", nil)
	if err == nil || !strings.Contains(err.Error(), "Access denied.") || !strings.Contains(err.Error(), "500") || !strings.Contains(err.Error(), "503") || strings.Contains(err.Error(), secret) {
		t.Fatalf("missing failure or leaked response body: %v", err)
	}
}

func TestAdminURLAndBodyLimits(t *testing.T) {
	for _, addr := range []string{"ftp://example.org", "://secret", "http://user:secret@localhost", "http://localhost?token=secret", "https://localhost/#secret"} {
		_, err := RegisterJobExecutor(addr, nil, &transport.RegistryParam{}, time.Second)
		if err == nil || strings.Contains(err.Error(), "secret") {
			t.Fatalf("unsafe error %v", err)
		}
	}
	large := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte(strings.Repeat(" ", 1<<20) + `{"code":200}`))
	}))
	defer large.Close()
	if _, err := ApiCallback(large.URL, nil, nil, time.Second); err == nil {
		t.Fatal("oversized response accepted")
	}
}

func TestAdminCompatibility(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("XXL-JOB-APPNAME") != "app" || r.Method != http.MethodPost {
			t.Error("missing header or wrong method")
		}
		w.Write([]byte(`{"code":200,"data":"ok"}`))
	}))
	defer server.Close()
	headers := map[string]string{"XXL-JOB-APPNAME": "app"}
	for _, call := range []func(string, map[string]string, *transport.RegistryParam, time.Duration) (map[string]any, error){RegisterJobExecutor, RemoveJobExecutor} {
		reply, err := call(server.URL, headers, &transport.RegistryParam{}, time.Second)
		if err != nil || reply["code"] != float64(200) || reply["data"] != "ok" {
			t.Fatalf("response %+v, %v", reply, err)
		}
	}
}

func TestSingleAddressRejectsBusinessFailure(t *testing.T) {
	for _, body := range []string{`{"code":500,"data":"rejected"}`, `{"code":null}`, `{"code":"200"}`, `{}`} {
		t.Run(body, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Write([]byte(body))
			}))
			defer server.Close()
			reply, err := ApiCallback(server.URL, nil, nil, time.Second)
			if err == nil {
				t.Fatalf("accepted %s", body)
			}
			if strings.Contains(body, "rejected") {
				var rejected *ResponseError
				if !errors.As(err, &rejected) || rejected.Code != 500 || reply["data"] != "rejected" {
					t.Fatalf("lost business response: %v, %v", reply, err)
				}
			}
		})
	}
}

func TestCallbackRejectionReportsReasonWithoutToken(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte(`{"code":500,"msg":"Invalid token sample-secret"}`))
	}))
	defer server.Close()
	s := NewAdminServer([]string{server.URL}, time.Second, time.Second, nil)
	s.AccessToken = map[string]string{"XXL-JOB-ACCESS-TOKEN": "sample-secret"}
	err := s.CallbackAdmin([]*transport.HandleCallbackParam{{LogId: 13}})
	var rejection *ResponseError
	if !errors.As(err, &rejection) || rejection.Message != "Invalid token [redacted]" || strings.Contains(err.Error(), "sample-secret") {
		t.Fatalf("unexpected callback error: %v", err)
	}
}
