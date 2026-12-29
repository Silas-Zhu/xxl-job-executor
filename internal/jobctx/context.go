// Package jobctx 在执行器、日志和业务辅助函数之间传递单次触发的信息。
package jobctx

import "context"

type key struct{}

// Data 创建后只读。Input 沿用 JobRunParam 的公开字段类型。
type Data struct {
	JobID   int32
	JobName string
	JobFunc string
	LogID   int64
	LogTime int64
	Input   map[string]any
	Index   int32
	Total   int32
}

// With 将本次任务的信息附加到可取消的父上下文。
func With(parent context.Context, data Data) context.Context {
	return context.WithValue(parent, key{}, data)
}

// From 兼容旧版业务测试通过字符串键 jobParam 传入的参数。
// 旧调用方可能只覆盖 inputParam，此时保留上层任务的分片和日志信息。
func From(ctx context.Context) Data {
	data, _ := ctx.Value(key{}).(Data)
	params, ok := ctx.Value("jobParam").(map[string]map[string]any)
	if !ok {
		return data
	}
	if input, exists := params["inputParam"]; exists {
		data.Input = input
	}
	if shard, exists := params["sharding"]; exists {
		data.Index, _ = shard["shardingIdx"].(int32)
		data.Total, _ = shard["shardingTotal"].(int32)
	}
	if meta, exists := params["logParam"]; exists {
		data.LogID, _ = meta["logId"].(int64)
		data.LogTime, _ = meta["logDateTime"].(int64)
		data.JobID, _ = meta["jobId"].(int32)
		data.JobName, _ = meta["jobName"].(string)
		data.JobFunc, _ = meta["jobFunc"].(string)
	}
	return data
}
