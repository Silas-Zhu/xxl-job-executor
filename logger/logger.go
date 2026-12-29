// Package logger 按触发日期和日志 ID 读写任务日志。
package logger

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/Silas-Zhu/xxl-job-executor/constants"
	"github.com/Silas-Zhu/xxl-job-executor/internal/jobctx"
)

// LogResult 使用从 1 开始的闭区间行号。没有新行时 ToLineNum 为 0。
type LogResult struct {
	FromLineNum int32  `json:"fromLineNum"`
	ToLineNum   int32  `json:"toLineNum"`
	LogContent  string `json:"logContent"`
	IsEnd       bool   `json:"isEnd"`
}

// Info 向当前任务追加一行日志。没有任务上下文时不写入。
func Info(ctx context.Context, args ...any) {
	if err := Write(ctx, args...); err != nil {
		log.Printf("xxl-job: %v", err)
	}
}

// Write 与 Info 的格式相同，并向调用方返回文件打开、写入和关闭错误。
func Write(ctx context.Context, args ...any) error {
	meta := jobctx.From(ctx)
	if meta.LogID == 0 {
		return nil
	}
	var line strings.Builder
	fmt.Fprintf(&line, "%s  [%s#%s]-[jobId:%d]  ", time.Now().Format(constants.DateTimeFormat), meta.JobName, meta.JobFunc, meta.JobID)
	for _, arg := range args {
		fmt.Fprint(&line, arg)
	}
	line.WriteString("\r\n")
	file, err := OpenLog(meta.LogTime, meta.LogID)
	if err != nil {
		return fmt.Errorf("open task log %d: %w", meta.LogID, err)
	}
	_, writeErr := file.WriteString(line.String())
	if err := errors.Join(writeErr, file.Close()); err != nil {
		return fmt.Errorf("write task log %d: %w", meta.LogID, err)
	}
	return nil
}

// BasePath 是日志及 GLUE 脚本的根目录。
func BasePath() string {
	if root := os.Getenv("XXL_JOB_LOG_PATH"); root != "" {
		return root
	}
	return constants.BasePath
}

// GetLogPath 返回指定日期的日志目录。
func GetLogPath(date time.Time) string {
	return filepath.Join(BasePath(), date.Format(constants.DateFormat))
}

// 数据目录由部署方控制。其下的路径解析限定在同一个打开的目录句柄内。
func openRoot(create bool) (*os.Root, error) {
	base := BasePath()
	if create {
		if err := os.MkdirAll(base, 0700); err != nil {
			return nil, err
		}
	}
	return os.OpenRoot(base)
}

// InitLogPath 创建当天的日志目录。
func InitLogPath() error {
	root, err := openRoot(true)
	if err != nil {
		return err
	}
	return errors.Join(root.MkdirAll(time.Now().Format(constants.DateFormat), 0700), root.Close())
}

// OpenLog 按触发日期打开日志，跨日执行时仍写入同一文件。
func OpenLog(logTime, logID int64) (*os.File, error) {
	return openLogFile(logTime, logID, true)
}

func openLogFile(logTime, logID int64, write bool) (file *os.File, err error) {
	root, err := openRoot(write)
	if err != nil {
		return nil, err
	}
	defer func() {
		if closeErr := root.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
			if file != nil {
				err = errors.Join(err, file.Close())
				file = nil
			}
		}
	}()
	date := time.UnixMilli(logTime)
	if logTime == 0 {
		date = time.Now()
	}
	dir := date.Format(constants.DateFormat)
	name := filepath.Join(dir, strconv.FormatInt(logID, 10)+".log")
	flags := os.O_RDONLY
	if write {
		if err := root.MkdirAll(dir, 0700); err != nil {
			return nil, err
		}
		flags = os.O_WRONLY | os.O_CREATE | os.O_APPEND
	}
	if info, statErr := root.Lstat(name); statErr == nil {
		if !info.Mode().IsRegular() {
			return nil, errors.New("task log must be a regular file")
		}
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return nil, statErr
	}
	return root.OpenFile(name, flags, 0600)
}

// ReadLog 兼容旧调用，读取失败时返回空内容。需要错误详情时使用 ReadLogResult。
func ReadLog(logTime, logID int64, from int32) (int32, string) {
	result, err := ReadLogResult(logTime, logID, from)
	if err != nil {
		log.Printf("xxl-job: read log %d: %v", logID, err)
		return 0, ""
	}
	return result.ToLineNum, result.LogContent
}

// ReadLogResult 读取指定行及其后的全部日志。兼容旧接口，文件不存在时 IsEnd 为 true。
func ReadLogResult(logTime, logID int64, from int32) (*LogResult, error) {
	return readLog(logTime, logID, from, 0, false)
}

// ErrLogPageTooLarge 表示远程日志无法在内存上限内返回完整行。
var ErrLogPageTooLarge = errors.New("log page exceeds 2 MiB, read the local task log")

// ReadLogPage 为调度中心按行分页，每页读满 1 MiB 后在行尾停止。
// 任务尚未写入首条日志时文件也可能不存在，结束状态由调度中心结合回调判定。
func ReadLogPage(logTime, logID int64, from int32) (*LogResult, error) {
	return readLog(logTime, logID, from, 1<<20, false)
}

// ReadRunningLogPage 只返回已换行的记录，避免调度中心跳过仍在追加的末行。
func ReadRunningLogPage(logTime, logID int64, from int32) (*LogResult, error) {
	return readLog(logTime, logID, from, 1<<20, true)
}

func readLog(logTime, logID int64, from int32, pageBytes int, running bool) (*LogResult, error) {
	if from < 1 {
		return nil, errors.New("fromLineNum must be positive")
	}
	file, err := openLogFile(logTime, logID, false)
	if errors.Is(err, os.ErrNotExist) {
		return &LogResult{FromLineNum: from, IsEnd: pageBytes == 0}, nil
	}
	if err != nil {
		return nil, err
	}
	result, readErr := readLines(file, from, pageBytes, running)
	if err := errors.Join(readErr, file.Close()); err != nil {
		return nil, fmt.Errorf("read task log %d: %w", logID, err)
	}
	return result, nil
}

func readLines(src io.Reader, from int32, pageBytes int, running bool) (*LogResult, error) {
	result := &LogResult{FromLineNum: from}
	reader := bufio.NewReader(src)
	var content strings.Builder
	var n int32
	completeBytes := 0
	for {
		part, err := reader.ReadSlice('\n')
		if len(part) > 0 && n+1 >= from {
			if pageBytes > 0 && content.Len()+len(part) > 2*pageBytes {
				return nil, ErrLogPageTooLarge
			}
			content.Write(part)
		}
		if err == bufio.ErrBufferFull {
			continue
		}
		if err == io.EOF {
			// 长行可能分多次 ReadSlice，只有遇到换行才能提交整行的内容和行号。
			if !running && content.Len() > completeBytes {
				result.ToLineNum = n + 1
				completeBytes = content.Len()
			}
			break
		}
		if err != nil {
			return nil, err
		}
		n++
		if n >= from {
			result.ToLineNum = n
			completeBytes = content.Len()
		}
		if pageBytes > 0 && content.Len() >= pageBytes {
			// Asseto 的已完成任务页面只查询一次，显式提示仍有后续日志。
			if _, err := reader.Peek(1); err == nil {
				fmt.Fprintf(&content, "[xxl-job: more log lines available from %d]\n", n+1)
				completeBytes = content.Len()
			} else if !errors.Is(err, io.EOF) {
				return nil, err
			}
			break
		}
	}
	result.LogContent = content.String()[:completeBytes]
	return result, nil
}
