package admin

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Silas-Zhu/xxl-job-executor/constants"
	"github.com/Silas-Zhu/xxl-job-executor/executor"
	"github.com/Silas-Zhu/xxl-job-executor/transport"
)

func TestAdminTransportUsesExplicitDialer(t *testing.T) {
	if adminTransport.DialContext == nil {
		t.Fatal("admin transport falls back to a dialer without a timeout")
	}
}

func TestRequestFailover(t *testing.T) {
	var attempts atomic.Int32
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		w.WriteHeader(503)
		w.Write([]byte(`{"code":200}`))
	}))
	defer bad.Close()
	s := NewAdminServer([]string{bad.URL, bad.URL + "/"}, time.Second, time.Second, nil)
	if s.request("registry", nil) == nil || attempts.Load() != 1 {
		t.Fatal("failed HTTP response accepted or sent twice")
	}
	good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"code":200}`))
	}))
	defer good.Close()
	s.Addresses.Store(good.URL, &Address{})
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			if err := s.request("callback", transport.CallbackRequest{}); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if attempts.Load() != 1 {
		t.Fatal("cooldown ignored")
	}
	s.Addresses.Delete(good.URL)
	if s.request("registry", nil) == nil || attempts.Load() != 2 {
		t.Fatal("unhealthy node not retried exactly once")
	}
}

func TestRejectInvalidResponses(t *testing.T) {
	redirected := atomic.Bool{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/registry":
			http.Redirect(w, r, "/redirect", http.StatusTemporaryRedirect)
		case "/api/registryRemove":
			w.Write([]byte(`{"code":"200"}`))
		case "/api/callback":
			w.Write([]byte("null"))
		default:
			redirected.Store(true)
		}
	}))
	defer server.Close()
	s := NewAdminServer([]string{server.URL}, time.Second, time.Second, nil)
	for _, action := range []string{"registry", "registryRemove", "callback"} {
		if s.request(action, nil) == nil {
			t.Errorf("invalid %s response accepted", action)
		}
	}
	if redirected.Load() {
		t.Fatal("followed unexpected redirect")
	}
}

func TestTimeoutConfiguredBeforeRegistration(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"code":200}`))
	}))
	defer server.Close()
	exec := executor.NewExecutor("demo", 8081)
	exec.ListenIP = "127.0.0.1"
	s := NewAdminServer([]string{server.URL}, 0, time.Second, exec)
	s.AccessToken = map[string]string{constants.AppNameHeader: "demo", constants.AccessTokenHeader: "test"}
	s.Timeout = time.Second
	if err := s.RegisterExecutor(); err != nil {
		t.Fatal(err)
	}
	if err := s.Unregister(); err != nil {
		t.Fatal(err)
	}
}
