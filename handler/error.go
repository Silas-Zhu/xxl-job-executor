package handler

import (
	"errors"
	"fmt"
)

var (
	// ErrCapacity 表示待执行总数或活动队列数已达到上限。
	ErrCapacity = errors.New("executor capacity exceeded")
	// ErrStopping 表示执行器已进入关闭流程，不再接受注册或触发。
	ErrStopping = errors.New("executor is stopping")
	// ErrDuplicateHandler 表示同名 BEAN 任务已注册。
	ErrDuplicateHandler = errors.New("duplicate job handler")
)

// ExecutorBlockStrategyErr 表示当前阻塞策略拒绝了新的触发。
type ExecutorBlockStrategyErr struct {
	msg string
}

// Temporary 表示任务空闲后可以重新触发。
func (*ExecutorBlockStrategyErr) Temporary() bool {
	return true
}

func (e *ExecutorBlockStrategyErr) Error() string {
	return e.msg
}

// 业务 error 可能包含空指针，Error 方法异常时仍需上报失败。
func jobErrorMessage(err error) (msg string) {
	defer func() {
		if recover() != nil {
			msg = fmt.Sprintf("cannot format job error: %T.Error() panicked", err)
		}
	}()
	return err.Error()
}
