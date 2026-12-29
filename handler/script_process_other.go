//go:build !linux && !darwin

package handler

import "os/exec"

// 其他平台沿用 exec.CommandContext 的直接子进程取消语义。
func configureScriptProcess(*exec.Cmd) {}
