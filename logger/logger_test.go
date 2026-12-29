package logger

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestReadLines(t *testing.T) {
	long := strings.Repeat("x", 8192)
	for _, tc := range []struct {
		text     string
		from, to int32
		want     string
	}{
		{"", 1, 0, ""},
		{"a\nb\n", 1, 2, "a\nb\n"},
		{"a\nb", 2, 2, "b"},
		{"a\nb\n", 3, 0, ""},
		{long + "\nb\n", 2, 2, "b\n"},
		{"a\n" + long, 2, 2, long},
	} {
		got, err := readLines(strings.NewReader(tc.text), tc.from, 0, false)
		if err != nil || got.ToLineNum != tc.to || got.FromLineNum != tc.from || got.LogContent != tc.want || got.IsEnd {
			t.Fatalf("from %d: %+v, %v", tc.from, got, err)
		}
	}
}

func TestTriggerDateAndLogErrors(t *testing.T) {
	root := t.TempDir()
	t.Setenv("XXL_JOB_LOG_PATH", root)
	date := time.Date(2020, 3, 1, 23, 59, 59, 0, time.Local).UnixMilli()
	ctx := context.WithValue(t.Context(), "jobParam", map[string]map[string]any{
		"logParam": {"logId": int64(9), "logDateTime": date, "jobName": "demo", "jobFunc": "fn", "jobId": int32(3)},
	})
	Info(ctx, "test", 42)
	path := filepath.Join(root, "2020-03-01", "9.log")
	if _, err := os.Stat(path); err != nil {
		t.Fatal(err)
	}
	n, text := ReadLog(date, 9, 1)
	if n != 1 || !strings.Contains(text, "[demo#fn]-[jobId:3]  test42") {
		t.Fatalf("read %d %q", n, text)
	}
	missing, err := ReadLogResult(date, 10, 1)
	if err != nil || !missing.IsEnd || missing.ToLineNum != 0 {
		t.Fatalf("missing result %+v %v", missing, err)
	}
	t.Setenv("XXL_JOB_LOG_PATH", path)
	if _, err := OpenLog(date, 9); err == nil {
		t.Fatal("expected invalid directory error")
	}
}

func TestWriteReportsFileError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("XXL_JOB_LOG_PATH", path)
	ctx := context.WithValue(t.Context(), "jobParam", map[string]map[string]any{"logParam": {"logId": int64(9)}})
	if err := Write(ctx, "test"); err == nil {
		t.Fatal("invalid log directory accepted")
	}
}

func TestLogRootBoundary(t *testing.T) {
	root, outside := t.TempDir(), t.TempDir()
	t.Setenv("XXL_JOB_LOG_PATH", root)
	date := time.Now()
	if err := os.Symlink(outside, GetLogPath(date)); err != nil {
		t.Skip(err)
	}
	if file, err := OpenLog(date.UnixMilli(), 12); err == nil {
		file.Close()
		t.Fatal("write outside root allowed")
	}
	if _, err := ReadLogPage(date.UnixMilli(), 12, 1); err == nil {
		t.Fatal("read outside root allowed")
	}
	entries, err := os.ReadDir(outside)
	if err != nil || len(entries) != 0 {
		t.Fatalf("unexpected external file: %v %v", entries, err)
	}
}

func TestLogPageHardLimit(t *testing.T) {
	if _, err := readLines(strings.NewReader(strings.Repeat("x", 8193)), 1, 4096, false); !errors.Is(err, ErrLogPageTooLarge) {
		t.Fatalf("missing upper bound: %v", err)
	}
}
