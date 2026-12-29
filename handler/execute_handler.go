package handler

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/Silas-Zhu/xxl-job-executor/internal/jobctx"
	"github.com/Silas-Zhu/xxl-job-executor/logger"
	"github.com/Silas-Zhu/xxl-job-executor/transport"
)

// ExecuteHandler 将调度请求解析为执行参数，并执行一次任务。
type ExecuteHandler interface {
	ParseJob(*transport.TriggerParam) (*JobRunParam, error)
	Execute(jobID int32, glueType string, job *JobRunParam) error
}

func newJob(t *transport.TriggerParam, tag string) *JobRunParam {
	return &JobRunParam{
		LogId:                 t.LogId,
		LogDateTime:           t.LogDateTime,
		JobName:               t.ExecutorHandler,
		JobTag:                tag,
		ShardIdx:              t.BroadcastIndex,
		ShardTotal:            t.BroadcastTotal,
		ExecutorBlockStrategy: t.ExecutorBlockStrategy,
		timeout:               time.Duration(t.ExecutorTimeout) * time.Second,
	}
}

// 计时从出队开始，排队和网络回调不占用执行时间。
func (job *JobRunParam) newContext(parent context.Context, jobID int32) (context.Context, context.CancelFunc) {
	ctx := jobctx.With(parent, jobctx.Data{
		JobID:   jobID,
		JobName: job.JobName,
		JobFunc: job.JobTag,
		LogID:   job.LogId,
		LogTime: job.LogDateTime,
		Index:   job.ShardIdx,
		Total:   job.ShardTotal,
		Input:   job.InputParam,
	})
	if job.timeout > 0 {
		return context.WithTimeout(ctx, job.timeout)
	}
	return context.WithCancel(ctx)
}

// 队列统一管理取消与超时。直接调用 Execute 的旧代码仍由执行函数创建上下文。
type contextHandler interface {
	ParseJob(*transport.TriggerParam) (*JobRunParam, error)
	execute(context.Context, string, *JobRunParam) error
}

func executeDirect(h contextHandler, jobID int32, glueType string, job *JobRunParam) error {
	if job == nil {
		return errors.New("missing job parameters")
	}
	ctx, cancel := job.newContext(context.Background(), jobID)
	defer cancel()
	job.CurrentCancelFunc = cancel
	err := runJob(ctx, h, glueType, job)
	if cause := ctx.Err(); cause != nil {
		err = cause
	}
	logJobFailure(ctx, err)
	return err
}

// BeanHandler 将 BEAN 调度请求交给已注册的 Go 函数。
type BeanHandler struct {
	RunFunc JobHandlerFunc
}

// ParseJob 按逗号分隔参数，仅首个等号分隔键和值。
func (b *BeanHandler) ParseJob(t *transport.TriggerParam) (*JobRunParam, error) {
	if t == nil {
		return nil, errors.New("empty trigger")
	}
	if b.RunFunc == nil {
		return nil, errors.New("missing BEAN handler")
	}
	job := newJob(t, runtime.FuncForPC(reflect.ValueOf(b.RunFunc).Pointer()).Name())
	job.InputParam = make(map[string]any)
	for pair := range strings.SplitSeq(t.ExecutorParams, ",") {
		if key, value, ok := strings.Cut(pair, "="); ok {
			job.InputParam[key] = value
		}
	}
	return job, nil
}

// Execute 直接执行一次 BEAN 任务，业务 panic 会转换为执行错误。
func (b *BeanHandler) Execute(jobID int32, glueType string, job *JobRunParam) error {
	return executeDirect(b, jobID, glueType, job)
}

func (b *BeanHandler) execute(ctx context.Context, _ string, _ *JobRunParam) error {
	if b.RunFunc == nil {
		return errors.New("missing BEAN handler")
	}
	return b.RunFunc(ctx)
}

func logJobFailure(ctx context.Context, err error) {
	if err != nil {
		logger.Info(ctx, "job failed: ", jobErrorMessage(err))
	}
}

// 只执行任务并处理 panic，结果确定前不做错误格式化或日志 IO。
func runJob(ctx context.Context, h contextHandler, glue string, job *JobRunParam) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("job panic: %v", v)
		}
	}()
	return h.execute(ctx, glue, job)
}

var scripts = map[string]struct{ command, suffix string }{
	"GLUE_SHELL":      {"bash", ".sh"},
	"GLUE_PYTHON":     {"python3", ".py"},
	"GLUE_NODEJS":     {"node", ".js"},
	"GLUE_PHP":        {"php", ".php"},
	"GLUE_POWERSHELL": {"pwsh", ".ps1"},
}

// ScriptHandler 通过本机解释器执行受支持的 GLUE 脚本。
type ScriptHandler struct{}

// ParseJob 校验脚本类型和内容，等待任务出队后再写入文件。
func (s *ScriptHandler) ParseJob(t *transport.TriggerParam) (*JobRunParam, error) {
	if t == nil {
		return nil, errors.New("empty trigger")
	}
	_, ok := scripts[t.GlueType]
	if !ok {
		return nil, fmt.Errorf("unsupported glueType %q", t.GlueType)
	}
	if t.GlueSource == "" {
		return nil, errors.New("empty script")
	}
	job := newJob(t, t.GlueType)
	job.source = t.GlueSource
	job.InputParam = map[string]any{"param": t.ExecutorParams}
	return job, nil
}

// 每次执行使用独占文件。文件名不接受请求参数或外部修改的 JobTag。
func writeScript(source, suffix string) (string, error) {
	dir, err := filepath.Abs(logger.BasePath())
	if err != nil {
		return "", err
	}
	file, err := os.CreateTemp(dir, ".glue-*"+suffix)
	if err != nil {
		return "", err
	}
	_, writeErr := file.WriteString(source)
	if err := errors.Join(writeErr, file.Close()); err != nil {
		return "", errors.Join(err, os.Remove(file.Name()))
	}
	return file.Name(), nil
}

// 脚本不继承宿主业务的令牌、数据库配置或解释器启动选项。
func scriptEnv() []string {
	env := make([]string, 0, 4)
	for _, key := range []string{"PATH", "LANG", "TZ", "SystemRoot"} {
		if value, ok := os.LookupEnv(key); ok {
			env = append(env, key+"="+value)
		}
	}
	return env
}

// Execute 将原始参数、分片序号和总数分别作为独立参数传入解释器。
func (s *ScriptHandler) Execute(jobID int32, glueType string, job *JobRunParam) error {
	return executeDirect(s, jobID, glueType, job)
}

func (s *ScriptHandler) execute(ctx context.Context, glueType string, job *JobRunParam) (err error) {
	spec, ok := scripts[glueType]
	if !ok {
		return fmt.Errorf("unsupported glueType %q", glueType)
	}
	if job.source == "" {
		return errors.New("empty script")
	}
	param, ok := job.InputParam["param"].(string)
	if !ok {
		return errors.New("invalid script parameter")
	}
	out, err := logger.OpenLog(job.LogDateTime, job.LogId)
	if err != nil {
		return fmt.Errorf("open script log: %w", err)
	}
	defer func() {
		if closeErr := out.Close(); closeErr != nil {
			err = errors.Join(err, fmt.Errorf("close script log: %w", closeErr))
		}
	}()
	path, err := writeScript(job.source, spec.suffix)
	if err != nil {
		return fmt.Errorf("write script: %w", err)
	}
	defer func() {
		if removeErr := os.Remove(path); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
			err = errors.Join(err, fmt.Errorf("remove script: %w", removeErr))
		}
	}()
	command := spec.command
	if command == "pwsh" {
		if _, err := exec.LookPath(command); errors.Is(err, exec.ErrNotFound) {
			command = "powershell"
		}
	}
	cmd := exec.CommandContext(ctx, command, path, param,
		strconv.Itoa(int(job.ShardIdx)), strconv.Itoa(int(job.ShardTotal)))
	cmd.Env = scriptEnv()
	configureScriptProcess(cmd)
	cmd.Stdout, cmd.Stderr = out, out
	logger.Info(ctx, "running ", glueType)
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("run %s: %w", glueType, err)
	}
	return nil
}
