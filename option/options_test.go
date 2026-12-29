package option

import (
	"testing"
	"time"
)

func TestDefaults(t *testing.T) {
	defaults := NewClientOptions(WithDefaultOptions())
	if defaults.AppName != "go-executor" || defaults.ClientPort != 8081 || defaults.BeatTime != 20*time.Second ||
		defaults.Timeout != 5*time.Second || len(defaults.ServerAddrs) != 1 || defaults.ServerAddrs[0] != "http://localhost:8080/xxl-job-admin/" {
		t.Fatalf("unexpected defaults %+v", defaults)
	}
	opts := NewClientOptions(WithAppName("demo"), WithClientPort(9000), WithServerAddrs("first", "second"), WithAccessToken("token"),
		WithTimeout(time.Second), WithBeatTime(10*time.Second), WithLogLevel(2), WithDefaultOptions())
	if opts.AppName != "demo" || opts.ClientPort != 9000 || len(opts.ServerAddrs) != 2 || opts.AccessToken != "token" ||
		opts.Timeout != time.Second || opts.BeatTime != 10*time.Second || opts.LogLevel != 2 {
		t.Fatal("explicit options overwritten")
	}
}
