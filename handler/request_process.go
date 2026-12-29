package handler

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"sync"

	"github.com/Silas-Zhu/xxl-job-executor/admin"
	"github.com/Silas-Zhu/xxl-job-executor/constants"
	"github.com/Silas-Zhu/xxl-job-executor/logger"
	"github.com/Silas-Zhu/xxl-job-executor/transport"
)

// RequestProcess 处理调度请求，并在关闭时等待已接收任务的回调。
type RequestProcess struct {
	adminServer *admin.XxlAdminServer
	JobHandler  *JobHandler
	ReqHandler  *HttpRequestHandler

	shutdownOnce sync.Once
	shutdownErr  error
}

// NewRequestProcess 为当前执行器创建独立的任务队列。
func NewRequestProcess(server *admin.XxlAdminServer, handler *HttpRequestHandler) *RequestProcess {
	if handler == nil {
		handler = &HttpRequestHandler{}
	}
	r := &RequestProcess{adminServer: server, ReqHandler: handler}
	r.JobHandler = &JobHandler{CallbackFunc: r.jobRunCallback}
	return r
}

// RegisterJob 注册 BEAN 任务，命名冲突时触发 panic。
func (r *RequestProcess) RegisterJob(name string, fn JobHandlerFunc) {
	r.JobHandler.RegisterJob(name, fn)
}

func newCallback(logID, logTime int64, err error) *transport.HandleCallbackParam {
	callback := &transport.HandleCallbackParam{
		LogId: logID, LogDateTim: logTime, Code: http.StatusOK, Msg: "success",
	}
	if err != nil {
		callback.Code = http.StatusInternalServerError
		// Asseto 将 handleMsg 保存到执行记录并转发给告警渠道。
		callback.Msg = jobErrorMessage(err)
		if err == errJobTimeout {
			callback.Code = 502 // XXL-JOB HANDLE_CODE_TIMEOUT
		}
	}
	return callback
}

func (r *RequestProcess) jobRunCallback(logID, logTime int64, err error) {
	callback := newCallback(logID, logTime, err)
	if sendErr := r.adminServer.CallbackAdmin([]*transport.HandleCallbackParam{callback}); sendErr != nil {
		log.Printf("xxl-job: callback failed logId=%d handleCode=%d: %v", logID, callback.Code, sendErr)
	}
}

func (r *RequestProcess) authenticate(req *http.Request) error {
	if req.Method != http.MethodPost {
		return errors.New("POST required")
	}
	token, app := r.adminServer.GetToken(), r.adminServer.GetAppName()
	tokens, apps := req.Header.Values(constants.AccessTokenHeader), req.Header.Values(constants.AppNameHeader)
	if token == "" || app == "" || len(tokens) != 1 || len(apps) != 1 || apps[0] != app ||
		subtle.ConstantTimeCompare([]byte(tokens[0]), []byte(token)) != 1 {
		return errors.New("invalid access token or AppName")
	}
	return nil
}

// ServeHTTP 保留 XXL-JOB 的业务码。只在鉴权通过后读取请求体。
func (r *RequestProcess) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	data, err := r.dispatch(w, req)
	reply := transport.Response{Code: http.StatusOK, Data: data}
	if err != nil {
		msg := err.Error()
		reply = transport.Response{Code: http.StatusInternalServerError, Msg: &msg}
	}
	if err := json.NewEncoder(w).Encode(reply); err != nil {
		log.Printf("xxl-job: write executor response: %v", err)
	}
}

func (r *RequestProcess) dispatch(w http.ResponseWriter, req *http.Request) (any, error) {
	if err := r.authenticate(req); err != nil {
		return nil, err
	}
	path := req.URL.EscapedPath()
	limit := int64(4 << 10)
	if path == "/trigger" {
		limit = 5 << 20
	}
	if req.ContentLength > limit {
		return nil, errors.New("request body too large")
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, req.Body, limit))
	if err != nil {
		return nil, errors.New("invalid or oversized request body")
	}
	switch path {
	case "/beat":
		return nil, r.ReqHandler.Beat()
	case "/log":
		result, err := r.ReqHandler.log(body, r.JobHandler)
		if errors.Is(err, logger.ErrLogPageTooLarge) {
			return nil, err
		}
		if err != nil {
			log.Printf("xxl-job: log query: %v", err)
			return nil, errors.New("cannot read task log")
		}
		return result, nil
	case "/idleBeat", "/kill":
		id, err := parseJobID(body)
		if err != nil {
			return nil, err
		}
		if path == "/kill" {
			r.JobHandler.CancelJob(id)
			return nil, nil
		}
		return nil, r.JobHandler.checkIdle(id)
	case "/trigger":
		trigger, err := r.ReqHandler.Run(body)
		if err != nil {
			return nil, err
		}
		return nil, r.JobHandler.PutJobToQueue(trigger)
	default:
		return nil, errors.New("unknown executor path")
	}
}

// Shutdown 先拒绝新任务，再停止续约和注销节点，最后等待回调完成。
func (r *RequestProcess) Shutdown() error {
	r.shutdownOnce.Do(func() {
		r.JobHandler.Stop()
		r.shutdownErr = r.adminServer.Unregister()
		r.JobHandler.workers.Wait()
	})
	return r.shutdownErr
}

// RemoveRegisterExecutor 实现 executor.Registry 的退出钩子。
func (r *RequestProcess) RemoveRegisterExecutor() {
	if err := r.Shutdown(); err != nil {
		log.Printf("xxl-job: shutdown: %v", err)
	}
}

// RegisterExecutor 仅在首次注册成功后启动续约。
func (r *RequestProcess) RegisterExecutor() error {
	if err := r.JobHandler.validateConfig(); err != nil {
		return err
	}
	if err := r.adminServer.RegisterExecutor(); err != nil {
		return err
	}
	go r.adminServer.AutoRegisterJobGroup()
	return nil
}

// HttpRequestHandler 解析并校验调度中心发送的 JSON 请求。
type HttpRequestHandler struct{}

// Beat 接收不携带任务参数的存活检查。
func (HttpRequestHandler) Beat() error { return nil }

// JobId 是空闲检查与终止任务的请求体。
type JobId struct {
	JobId int32 `json:"jobId"`
}

func parseJobID(body []byte) (int32, error) {
	var job JobId
	if err := json.Unmarshal(body, &job); err != nil {
		return 0, errors.New("invalid job request")
	}
	if job.JobId <= 0 {
		return 0, errors.New("invalid jobId")
	}
	return job.JobId, nil
}

// IdleBeat 解析需要检查的任务 ID。
func (HttpRequestHandler) IdleBeat(body []byte) (int32, error) { return parseJobID(body) }

// Kill 解析需要终止的任务 ID。
func (HttpRequestHandler) Kill(body []byte) (int32, error) { return parseJobID(body) }

// Run 解析触发请求，拒绝无法关联回调的无效日志标识。
func (HttpRequestHandler) Run(body []byte) (*transport.TriggerParam, error) {
	var trigger transport.TriggerParam
	if err := json.Unmarshal(body, &trigger); err != nil {
		return nil, errors.New("invalid trigger request")
	}
	if err := validateTrigger(&trigger); err != nil {
		return nil, err
	}
	return &trigger, nil
}

// Log 从请求指定的行开始读取日志。
func (h HttpRequestHandler) Log(body []byte) (*logger.LogResult, error) {
	return h.log(body, nil)
}

func (HttpRequestHandler) log(body []byte, jobs *JobHandler) (*logger.LogResult, error) {
	var req transport.LogRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return nil, errors.New("invalid log request")
	}
	if req.LogId <= 0 || req.LogDateTim <= 0 || req.FromLineNum < 1 {
		return nil, errors.New("invalid logId, logDateTime or fromLineNum")
	}
	if jobs != nil {
		if logTime, ok := jobs.activeLogs.Load(req.LogId); ok && logTime == req.LogDateTim {
			return logger.ReadRunningLogPage(req.LogDateTim, req.LogId, req.FromLineNum)
		}
	}
	return logger.ReadLogPage(req.LogDateTim, req.LogId, req.FromLineNum)
}
