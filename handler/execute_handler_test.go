package handler

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Silas-Zhu/xxl-job-executor/logger"
	"github.com/Silas-Zhu/xxl-job-executor/transport"
)

func BenchmarkBeanParse(b *testing.B) {
	bean := BeanHandler{RunFunc: func(context.Context) error { return nil }}
	task := &transport.TriggerParam{ExecutorParams: "name=World,mode=test,batch=123,code=a=b"}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := bean.ParseJob(task); err != nil {
			b.Fatal(err)
		}
	}
}

func TestBeanParameters(t *testing.T) {
	bean := BeanHandler{RunFunc: func(context.Context) error { return nil }}
	task, err := bean.ParseJob(&transport.TriggerParam{ExecutorParams: "key=a=b,c=,invalid"})
	if err != nil || task.InputParam["key"] != "a=b" || task.InputParam["c"] != "" || len(task.InputParam) != 2 {
		t.Fatalf("unexpected params: %+v, %v", task, err)
	}
}

func TestScript(t *testing.T) {
	t.Setenv("XXL_JOB_LOG_PATH", t.TempDir())
	task := trigger(23)
	task.GlueType = "GLUE_SHELL"
	task.ExecutorParams = "a=b"
	task.GlueSource = "printf '%s %s %s' \"$1\" \"$2\" \"$3\""
	task.BroadcastIndex = 1
	task.BroadcastTotal = 2
	s := ScriptHandler{}
	job, err := s.ParseJob(task)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Execute(task.JobId, task.GlueType, job); err != nil {
		t.Fatal(err)
	}
	n, body := logger.ReadLog(task.LogDateTime, task.LogId, 1)
	if n != 2 || !strings.HasSuffix(body, "a=b 1 2") || strings.Contains(body, "printf") {
		t.Fatalf("log %d %q", n, body)
	}
	task.GlueType = "UNKNOWN"
	if _, err := s.ParseJob(task); err == nil {
		t.Fatal("unexpected script type accepted")
	}
}

func TestBeanPanic(t *testing.T) {
	t.Setenv("XXL_JOB_LOG_PATH", t.TempDir())
	h := BeanHandler{RunFunc: func(context.Context) error { panic("test panic") }}
	job, err := h.ParseJob(trigger(31))
	if err != nil {
		t.Fatal(err)
	}
	if err := h.Execute(1, "BEAN", job); err == nil || !strings.Contains(err.Error(), "test panic") {
		t.Fatalf("panic returned %v", err)
	}
}

func TestScriptIsolation(t *testing.T) {
	root := t.TempDir()
	t.Setenv("XXL_JOB_LOG_PATH", root)
	t.Setenv("XXL_JOB_ACCESS_TOKEN", "private-token")
	task := trigger(45)
	task.GlueType = "GLUE_SHELL"
	task.GlueSource = `test -z "$XXL_JOB_ACCESS_TOKEN"`
	s := ScriptHandler{}
	job, err := s.ParseJob(task)
	if err != nil {
		t.Fatal(err)
	}
	if job.timeout != 0 {
		t.Fatal("unexpected script timeout")
	}
	job.JobTag = filepath.Join(root, "unrelated")
	if err := s.Execute(task.JobId, task.GlueType, job); err != nil {
		t.Fatal(err)
	}
	items, err := os.ReadDir(root)
	if err != nil || len(items) != 1 || !items[0].IsDir() {
		t.Fatalf("expected only log directory: %v %v", items, err)
	}
}

func TestScriptHonorsSchedulerTimeout(t *testing.T) {
	tr := trigger(1)
	tr.GlueType = "GLUE_SHELL"
	tr.GlueSource = "echo done"
	tr.ExecutorTimeout = 3600
	job, err := (&ScriptHandler{}).ParseJob(tr)
	if err != nil || job.timeout != time.Hour {
		t.Fatalf("script timeout %v: %v", job, err)
	}
}
