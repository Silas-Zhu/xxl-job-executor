package admin

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/Silas-Zhu/xxl-job-executor/constants"
	"github.com/Silas-Zhu/xxl-job-executor/executor"
	"github.com/Silas-Zhu/xxl-job-executor/transport"
)

// XxlAdminServer 管理一组调度中心。首次注册后不要修改配置和鉴权头。
type XxlAdminServer struct {
	AccessToken map[string]string
	Timeout     time.Duration
	Addresses   sync.Map
	Registry    *transport.RegistryParam
	BeatTime    time.Duration

	executor      *executor.Executor
	heartbeatMu   sync.Mutex
	stopHeartbeat chan struct{}
	closed        bool
	unregisterErr error
}

// Address 发布后只读，更新时替换整个快照。
type Address struct {
	Valid       int
	RequestTime int64
}

// NewAdminServer 创建调度中心客户端，合并重复地址。
func NewAdminServer(addresses []string, timeout, beatTime time.Duration, exec *executor.Executor) *XxlAdminServer {
	s := &XxlAdminServer{Timeout: timeout, BeatTime: beatTime, executor: exec}
	for _, address := range addresses {
		address = strings.TrimRight(strings.TrimSpace(address), "/")
		if address != "" {
			s.Addresses.Store(address, &Address{})
		}
	}
	return s
}

// RegisterExecutor 完成首次注册。注册成功后才能发送续约。
func (s *XxlAdminServer) RegisterExecutor() error {
	s.heartbeatMu.Lock()
	defer s.heartbeatMu.Unlock()
	if s.closed {
		return errors.New("executor is closed")
	}
	if s.stopHeartbeat != nil {
		return errors.New("executor already registered")
	}
	if s.BeatTime <= 0 || s.Timeout <= 0 {
		return errors.New("BeatTime and Timeout must be positive")
	}
	if s.executor == nil {
		return errors.New("executor is required")
	}
	if token := s.GetToken(); token == "" || strings.TrimSpace(token) != token {
		return errors.New("invalid AccessToken")
	}
	if name := s.GetAppName(); name == "" || strings.TrimSpace(name) != name || name != s.executor.AppName {
		return errors.New("invalid AppName")
	}
	addr, err := s.executor.RegisterAddr()
	if err != nil {
		return fmt.Errorf("resolve executor address: %w", err)
	}
	registry := &transport.RegistryParam{
		RegistryGroup: "EXECUTOR",
		RegistryKey:   s.executor.AppName,
		RegistryValue: addr,
	}
	if err := s.request("registry", registry); err != nil {
		return fmt.Errorf("register executor: %w", err)
	}
	s.Registry = registry
	s.stopHeartbeat = make(chan struct{})
	return nil
}

// AutoRegisterJobGroup 按 BeatTime 续约，注销时停止。
func (s *XxlAdminServer) AutoRegisterJobGroup() {
	s.heartbeatMu.Lock()
	stop := s.stopHeartbeat
	s.heartbeatMu.Unlock()
	if stop == nil {
		return
	}
	ticker := time.NewTicker(s.BeatTime)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			s.heartbeatMu.Lock()
			// 注销必须等待已发出的续约完成，且不能再发送新的续约。
			if s.closed {
				s.heartbeatMu.Unlock()
				return
			}
			err := s.request("registry", s.Registry)
			s.heartbeatMu.Unlock()
			if err != nil {
				log.Printf("xxl-job: heartbeat: %v", err)
			}
		}
	}
}

// Unregister 停止续约并注销。并发调用会得到同一次注销的结果。
func (s *XxlAdminServer) Unregister() error {
	s.heartbeatMu.Lock()
	defer s.heartbeatMu.Unlock()
	s.closed = true
	if s.stopHeartbeat != nil {
		close(s.stopHeartbeat)
		s.stopHeartbeat = nil
		s.unregisterErr = s.request("registryRemove", s.Registry)
	}
	return s.unregisterErr
}

// RemoveRegisterExecutor 保留原有调用方式。需要处理注销失败时使用 Unregister。
func (s *XxlAdminServer) RemoveRegisterExecutor() {
	if err := s.Unregister(); err != nil {
		log.Printf("xxl-job: unregister: %v", err)
	}
}

// CallbackAdmin 将执行结果发送至首个成功响应的调度中心。
func (s *XxlAdminServer) CallbackAdmin(items []*transport.HandleCallbackParam) error {
	return s.request("callback", transport.CallbackRequest{CallbackList: items})
}

// 优先访问健康节点。所有健康节点失败时再尝试冷却中的节点，每个地址只访问一次。
func (s *XxlAdminServer) request(action string, payload any) error {
	if s.Timeout <= 0 {
		return errors.New("admin client requires a positive timeout")
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("encode %s request: %w", action, err)
	}
	// 每次请求取当前 Timeout，连接池由 adminTransport 共享。
	client := newHTTPClient(s.Timeout)
	const cooldownSeconds = 10
	now := time.Now().Unix()
	var fallback []string
	var failures []error
	try := func(addr string) bool {
		_, err := send(client, addr, action, s.AccessToken, data)
		state := &Address{Valid: 1, RequestTime: time.Now().Unix()}
		if err != nil {
			state.Valid = -1
			host := "<invalid address>"
			if u, parseErr := url.Parse(addr); parseErr == nil && u.Host != "" {
				host = u.Host
			}
			failures = append(failures, fmt.Errorf("%s on %s: %w", action, host, err))
		}
		s.Addresses.Store(addr, state)
		return err == nil
	}
	var success bool
	s.Addresses.Range(func(k, v any) bool {
		addr, ok := k.(string)
		state, valid := v.(*Address)
		if !ok || !valid || state == nil {
			failures = append(failures, errors.New("invalid admin address entry"))
			return true
		}
		if state.Valid < 0 && now-state.RequestTime < cooldownSeconds {
			fallback = append(fallback, addr)
			return true
		}
		success = try(addr)
		return !success
	})
	if success {
		return nil
	}
	for _, addr := range fallback {
		if try(addr) {
			return nil
		}
	}
	if len(failures) == 0 {
		return errors.New("no admin address configured")
	}
	return errors.Join(failures...)
}

// GetToken 返回当前执行器使用的访问令牌。
func (s *XxlAdminServer) GetToken() string { return s.AccessToken[constants.AccessTokenHeader] }

// GetAppName 返回注册与鉴权使用的执行器组名。
func (s *XxlAdminServer) GetAppName() string { return s.AccessToken[constants.AppNameHeader] }
