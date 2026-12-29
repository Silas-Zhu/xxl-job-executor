// Package transport 定义 XXL-JOB 3.5.0 的 JSON 请求和响应结构。
package transport

// TriggerParam 描述一次调度，JobId 标识任务，LogId 标识本次触发。
type TriggerParam struct {
	JobId                 int32  `json:"jobId"`                 // 任务ID
	ExecutorHandler       string `json:"executorHandler"`       // 任务标识
	ExecutorParams        string `json:"executorParams"`        // 任务参数
	ExecutorBlockStrategy string `json:"executorBlockStrategy"` // 任务阻塞策略，可选值参考 com.xxl.job.core.enums.ExecutorBlockStrategyEnum
	ExecutorTimeout       int32  `json:"executorTimeout"`       // 任务超时时间，单位秒，大于零时生效
	LogId                 int64  `json:"logId"`                 // 本次调度日志ID
	LogDateTime           int64  `json:"logDateTime"`           // 本次调度日志时间
	GlueType              string `json:"glueType"`              // 任务模式，可选值参考 com.xxl.job.core.glue.GlueTypeEnum
	GlueSource            string `json:"glueSource"`            // GLUE脚本代码
	GlueUpdatetime        int64  `json:"glueUpdatetime"`        // GLUE脚本更新时间，用于判定脚本是否变更以及是否需要刷新
	BroadcastIndex        int32  `json:"broadcastIndex"`        // 分片参数：当前分片
	BroadcastTotal        int32  `json:"broadcastTotal"`        // 分片参数：总分片
}

// Response 的 Code 是 XXL-JOB 业务码，与 HTTP 状态码独立。
type Response struct {
	Code int32   `json:"code"`
	Msg  *string `json:"msg"`
	Data any     `json:"data"`

	// Deprecated: 3.5 uses Data.
	Content any `json:"content,omitempty"`
}

// CallbackRequest 包装同一执行器组的执行结果列表。
type CallbackRequest struct {
	CallbackList []*HandleCallbackParam `json:"callbackList"`
}

// HandleCallbackParam 使用触发时的日志 ID 和毫秒时间戳关联调度记录。
type HandleCallbackParam struct {
	LogId      int64  `json:"logId"`
	LogDateTim int64  `json:"logDateTime"`
	Code       int32  `json:"handleCode"`
	Msg        string `json:"handleMsg"`
}

// RegistryParam 是注册、续约和注销共用的节点标识。
type RegistryParam struct {
	RegistryGroup string `json:"registryGroup"`
	RegistryKey   string `json:"registryKey"`
	RegistryValue string `json:"registryValue"`
}

// LogRequest 使用从 1 开始的行号查询任务日志。
type LogRequest struct {
	LogDateTim  int64 `json:"logDateTime"`
	LogId       int64 `json:"logId"`
	FromLineNum int32 `json:"fromLineNum"`
}
