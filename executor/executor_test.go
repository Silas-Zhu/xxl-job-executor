package executor

import (
	"errors"
	"net"
	"strings"
	"testing"
	"time"
)

type rejectingRegistry struct {
	exec     *Executor
	listener *net.TCPListener
	err      error
	removed  bool
}

func (r *rejectingRegistry) RegisterExecutor() error {
	r.listener = r.exec.listener.(*net.TCPListener)
	return r.err
}

func (r *rejectingRegistry) RemoveRegisterExecutor() { r.removed = true }

func TestRegistrationFailureReleasesListener(t *testing.T) {
	e := NewExecutor("demo", 0)
	e.SetServer(NewHttpServer(nil))
	registry := &rejectingRegistry{exec: e, err: errors.New("rejected")}
	if err := e.RunWithRegistry(registry); !errors.Is(err, registry.err) {
		t.Fatalf("startup: %v", err)
	}
	if registry.removed || registry.listener == nil {
		t.Fatal("unexpected registration sequence")
	}
	// 在原监听器上验证关闭，不通过抢占同一端口判断。
	registry.listener.SetDeadline(time.Now())
	if conn, err := registry.listener.Accept(); !errors.Is(err, net.ErrClosed) {
		if conn != nil {
			conn.Close()
		}
		t.Fatalf("listener still open: %v", err)
	}
}

func TestRegisterAddressPolicy(t *testing.T) {
	e := NewExecutor("demo", 8081)
	e.ListenIP = "127.0.0.1"
	if addr, err := e.RegisterAddr(); err != nil || addr != "http://127.0.0.1:8081/" {
		t.Fatalf("bind address %q %v", addr, err)
	}
	e.AdvertiseURL = "http://executor.internal:8081/"
	if addr, err := e.RegisterAddr(); err != nil || addr != e.AdvertiseURL {
		t.Fatalf("internal address %q %v", addr, err)
	}
	e.AdvertiseURL = "https://jobs.example.org/gateway"
	if addr, err := e.RegisterAddr(); err != nil || addr != "https://jobs.example.org/gateway/" {
		t.Fatalf("advertised address %q %v", addr, err)
	}
	for _, base := range []string{"ftp://example.org", "https://example.org?key=secret", "https://user:secret@example.org", "https://example.org/#token"} {
		e.AdvertiseURL = base
		if _, err := e.RegisterAddr(); err == nil {
			t.Fatal("accepted invalid advertised URL")
		}
	}
}

func TestAdvertiseURLBoundaries(t *testing.T) {
	const base = "http://jobs/"
	maxAddr := base + strings.Repeat("a", 255-len(base)-1)
	for _, tc := range []struct{ addr, want string }{
		{maxAddr + "///", maxAddr + "/"},
		{maxAddr + "a", ""},
		{base + "a,b", ""},
		{base + "a%2Cb", base + "a%2Cb/"},
		{"http://jobs:8081:8082", ""},
		{"http://jobs:abc:8081", ""},
		{"http://::1:8081/", ""},
		{"http://[jobs]:8081/", ""},
		{"http://jobs:0", ""},
		{"http://jobs:65536", ""},
		{"http://jobs:", ""},
		{"http://jobs:1", "http://jobs:1/"},
		{"http://[::1]:65535", "http://[::1]:65535/"},
		{"http://[::1]", "http://[::1]/"},
	} {
		e := NewExecutor("demo", 8081)
		e.AdvertiseURL = tc.addr
		got, err := e.RegisterAddr()
		if got != tc.want || (err != nil) != (tc.want == "") {
			t.Errorf("RegisterAddr(%q) = %q, %v, want %q", tc.addr, got, err, tc.want)
		}
	}
}
