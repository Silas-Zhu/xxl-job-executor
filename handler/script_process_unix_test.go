//go:build linux || darwin

package handler

import (
	"context"
	"io"
	"os/exec"
	"testing"
	"time"
)

func TestScriptCancellationStopsChildren(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cmd := exec.CommandContext(ctx, "bash", "-c", "sleep 5 & echo ready; wait")
	configureScriptProcess(cmd)
	r, w := io.Pipe()
	defer r.Close()
	defer w.Close()
	// os/exec 等待所有 stdout 写端关闭。残留的 sleep 将使 Wait 一直阻塞。
	cmd.Stdout = w
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait(); w.Close() }()
	if _, err := io.ReadFull(r, make([]byte, len("ready\n"))); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("script completed despite cancellation")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("child retained stdout after cancellation")
	}
}
