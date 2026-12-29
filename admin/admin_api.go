// Package admin 负责执行器向调度中心注册、续约、注销和回调。
package admin

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/Silas-Zhu/xxl-job-executor/constants"
	"github.com/Silas-Zhu/xxl-job-executor/transport"
)

// ResponseError 表示调度中心返回的 HTTP 或业务错误。业务码仅在 HTTP 请求成功时有效。
type ResponseError struct {
	StatusCode int
	Code       int
	Message    string
}

func (e *ResponseError) Error() string {
	if e.StatusCode < 200 || e.StatusCode >= 300 {
		return fmt.Sprintf("admin returned HTTP %d", e.StatusCode)
	}
	if e.Message != "" {
		return fmt.Sprintf("admin returned business code %d: %s", e.Code, e.Message)
	}
	return fmt.Sprintf("admin returned business code %d", e.Code)
}

// ApiCallback 向单个调度中心发送一批执行结果，保留原始响应字段。
func ApiCallback(address string, headers map[string]string, items []*transport.HandleCallbackParam, timeout time.Duration) (map[string]any, error) {
	return postJSON(timeout, address, "callback", headers, transport.CallbackRequest{CallbackList: items})
}

// RegisterJobExecutor 向单个调度中心注册或续约。
func RegisterJobExecutor(address string, headers map[string]string, param *transport.RegistryParam, timeout time.Duration) (map[string]any, error) {
	return postJSON(timeout, address, "registry", headers, param)
}

// RemoveJobExecutor 从单个调度中心注销执行器。
func RemoveJobExecutor(address string, headers map[string]string, param *transport.RegistryParam, timeout time.Duration) (map[string]any, error) {
	return postJSON(timeout, address, "registryRemove", headers, param)
}

// 遵循标准代理配置，内网调度中心可通过 NO_PROXY 直连。
var adminTransport = &http.Transport{
	// 连接池的拨号可在请求取消后继续，沿用标准库的 30 秒拨号上限。
	DialContext:            (&net.Dialer{Timeout: 30 * time.Second}).DialContext,
	Proxy:                  http.ProxyFromEnvironment,
	MaxResponseHeaderBytes: 32 << 10,
	MaxIdleConns:           32,
	MaxIdleConnsPerHost:    8,
	IdleConnTimeout:        90 * time.Second,
	TLSHandshakeTimeout:    5 * time.Second,
	DisableCompression:     true,
}

func newHTTPClient(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout:   timeout,
		Transport: adminTransport,
		// 避免将调度中心的自定义鉴权头转发给重定向目标。
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

func postJSON(timeout time.Duration, address, action string, headers map[string]string, payload any) (map[string]any, error) {
	if timeout <= 0 {
		return nil, errors.New("admin timeout must be positive")
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("encode %s request: %w", action, err)
	}
	body, err := send(newHTTPClient(timeout), address, action, headers, data)
	if body == nil {
		return nil, err
	}
	// 兼容单地址接口。即使业务拒绝，也保留调度中心返回的原始字段。
	var result map[string]any
	if decodeErr := json.Unmarshal(body, &result); decodeErr != nil {
		return nil, errors.Join(err, fmt.Errorf("decode %s result: %w", action, decodeErr))
	}
	return result, err
}

// send 为单地址和故障转移请求统一校验 HTTP 状态、响应大小和业务码。
func send(client *http.Client, address, action string, headers map[string]string, data []byte) (body []byte, err error) {
	base, err := url.Parse(address)
	if err != nil || (base.Scheme != "http" && base.Scheme != "https") || base.Hostname() == "" ||
		base.User != nil || base.RawQuery != "" || base.ForceQuery || base.Fragment != "" {
		// 不在错误中回显可能包含账号或令牌的原始地址。
		return nil, errors.New("invalid admin URL: expected an HTTP(S) base URL without credentials, query or fragment")
	}
	endpoint := strings.TrimRight(base.String(), "/") + "/api/" + action
	req, err := http.NewRequest(http.MethodPost, endpoint, bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("build %s request: %w", action, err)
	}
	req.Header.Set("Content-Type", "application/json;charset=UTF-8")
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() {
		if closeErr := resp.Body.Close(); closeErr != nil {
			err = errors.Join(err, fmt.Errorf("close %s response: %w", action, closeErr))
		}
	}()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, &ResponseError{StatusCode: resp.StatusCode}
	}
	const maxResponse = 1 << 20
	body, err = io.ReadAll(io.LimitReader(resp.Body, maxResponse+1))
	if err != nil {
		return nil, fmt.Errorf("read %s response: %w", action, err)
	}
	if len(body) > maxResponse {
		return nil, errors.New("admin response exceeds 1 MiB")
	}
	var reply struct {
		Code    *int   `json:"code"`
		Message string `json:"msg"`
	}
	if err := json.Unmarshal(body, &reply); err != nil {
		return nil, fmt.Errorf("decode %s response: %w", action, err)
	}
	if reply.Code == nil {
		return nil, errors.New("missing admin response code")
	}
	if *reply.Code != http.StatusOK {
		// 只提取调度中心的业务说明，避免记录整个响应或回显访问令牌。
		if token := req.Header.Get(constants.AccessTokenHeader); token != "" {
			reply.Message = strings.ReplaceAll(reply.Message, token, "[redacted]")
		}
		return body, &ResponseError{StatusCode: resp.StatusCode, Code: *reply.Code, Message: reply.Message}
	}
	return body, nil
}
