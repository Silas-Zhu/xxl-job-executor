//go:build linux || darwin

package handler

import (
	"errors"
	"os"
	"os/exec"
	"syscall"
)

// 脚本可能启动子进程。取消时终止本次执行独占的进程组，避免只退出解释器。
func configureScriptProcess(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		if errors.Is(err, syscall.ESRCH) {
			return os.ErrProcessDone
		}
		return err
	}
}
