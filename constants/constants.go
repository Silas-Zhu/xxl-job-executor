// Package constants 定义执行器与调度中心共享的协议字段和任务策略。
package constants

// 注册、心跳、调度和回调使用相同的鉴权头。
const (
	AccessTokenHeader = "XXL-JOB-ACCESS-TOKEN"
	AppNameHeader     = "XXL-JOB-APPNAME"
)

// 日志和脚本目录的默认配置。运行时根目录由 logger.BasePath 解析。
const (
	DateTimeFormat = "2006-01-02 15:04:05"
	DateFormat     = "2006-01-02"
	BasePath       = "/data/applogs/xxl-job/jobhandler/"
	GlueSourcePath = BasePath + "gluesource/"
	GluePrefix     = "GLUE_"
	GluePrefixLen  = len(GluePrefix)
)

// 阻塞处理策略
const (
	SerialExecution = "SERIAL_EXECUTION" //单机串行
	DiscardLater    = "DISCARD_LATER"    //丢弃后续调度
	CoverEarly      = "COVER_EARLY"      //覆盖之前调度
)
