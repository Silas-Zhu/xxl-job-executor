// Package executor 管理执行器的监听端口和注册生命周期。
package executor

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Executor 负责单个 HTTP 服务。启动后不可更改 AppName 和 Port。
type Executor struct {
	ListenIP     string
	AdvertiseURL string
	AppName      string
	Port         int

	mu         sync.Mutex
	httpServer *http.Server
	listener   net.Listener
	closed     bool
}

// NewExecutor 创建尚未监听的执行器。
func NewExecutor(appName string, port int) *Executor {
	return &Executor{AppName: appName, Port: port}
}

// NewHttpServer 创建带并发上限和读写超时的执行器 HTTP 服务。
func NewHttpServer(handler http.Handler) *http.Server {
	if handler == nil {
		handler = http.NotFoundHandler()
	}
	return &http.Server{
		Handler:           handler,
		MaxHeaderBytes:    16 << 10,
		ReadHeaderTimeout: 3 * time.Second,
		ReadTimeout:       3 * time.Second,
		WriteTimeout:      3 * time.Second,
		IdleTimeout:       15 * time.Second,
	}
}

// SetServer 在启动前配置执行器的 HTTP 服务。
func (e *Executor) SetServer(server *http.Server) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.httpServer = server
}

// GetRegisterAddr 在无法获取注册地址时返回空字符串。需要错误详情时使用 RegisterAddr。
func (e *Executor) GetRegisterAddr() string {
	addr, err := e.RegisterAddr()
	if err != nil {
		log.Printf("xxl-job: resolve executor address: %v", err)
	}
	return addr
}

// RegisterAddr 优先使用显式注册地址，其次使用指定监听 IP，最后自动选择非回环 IPv4。
func (e *Executor) RegisterAddr() (string, error) {
	e.mu.Lock()
	port := e.Port
	if e.listener != nil {
		// 对于端口 0，只有监听成功后才能确定系统分配的端口。
		port = e.listener.Addr().(*net.TCPAddr).Port
	}
	e.mu.Unlock()
	if e.AdvertiseURL != "" {
		return normalizeAdvertiseURL(e.AdvertiseURL)
	}
	if port < 1 || port > 65535 {
		return "", fmt.Errorf("invalid executor port %d", port)
	}
	if ip := net.ParseIP(e.ListenIP); ip != nil && !ip.IsUnspecified() {
		return "http://" + net.JoinHostPort(e.ListenIP, strconv.Itoa(port)) + "/", nil
	}
	interfaces, err := net.Interfaces()
	if err != nil {
		return "", fmt.Errorf("list interfaces: %w", err)
	}
	var failures []error
	for _, iface := range interfaces {
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
			continue
		}
		addrs, err := iface.Addrs()
		if err != nil {
			failures = append(failures, fmt.Errorf("read interface %s: %w", iface.Name, err))
			continue
		}
		for _, addr := range addrs {
			network, ok := addr.(*net.IPNet)
			if ok && !network.IP.IsLoopback() && network.IP.To4() != nil {
				return fmt.Sprintf("http://%s:%d/", network.IP, port), nil
			}
		}
	}
	return "", errors.Join(errors.New("no non-loopback IPv4 address available"), errors.Join(failures...))
}

func normalizeAdvertiseURL(address string) (string, error) {
	u, err := url.Parse(address)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return "", errors.New("advertiseURL requires an HTTP(S) base URL without credentials, query or fragment")
	}
	// URL.Port 只识别最后一段端口，还需验证剩余主机部分。
	if strings.HasPrefix(u.Host, "[") {
		ip, err := netip.ParseAddr(u.Hostname())
		if err != nil || !ip.Is6() {
			return "", errors.New("advertiseURL requires a valid IPv6 address inside brackets")
		}
	} else if strings.ContainsAny(u.Hostname(), "[]:") {
		return "", errors.New("advertiseURL must have a single port and bracketed IPv6 addresses")
	}
	if rawPort := u.Port(); rawPort != "" || strings.HasSuffix(u.Host, ":") {
		port, err := strconv.Atoi(rawPort)
		if err != nil || port < 1 || port > 65535 {
			return "", errors.New("advertiseURL port must be between 1 and 65535")
		}
	}
	// Asseto 将注册地址存入 varchar(255)，并用逗号拼接节点列表。
	addr := strings.TrimRight(u.String(), "/") + "/"
	if len(addr) > 255 || strings.Contains(addr, ",") {
		return "", errors.New("normalized advertiseURL must not exceed 255 characters or contain a comma")
	}
	return addr, nil
}

// Registry 将节点注册与监听生命周期绑定。
type Registry interface {
	RegisterExecutor() error
	RemoveRegisterExecutor()
}

// Run 仅启动 HTTP 服务，不向调度中心注册。
func (e *Executor) Run() error { return e.RunWithRegistry(nil) }

func (e *Executor) listen() (net.Listener, *http.Server, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	switch {
	case e.closed:
		return nil, nil, net.ErrClosed
	case e.listener != nil:
		return nil, nil, errors.New("executor already running")
	case e.httpServer == nil:
		return nil, nil, errors.New("missing executor HTTP server")
	}
	if e.ListenIP != "" && net.ParseIP(e.ListenIP) == nil {
		return nil, nil, errors.New("listenIP must be an IP address")
	}
	ln, err := net.Listen("tcp", net.JoinHostPort(e.ListenIP, strconv.Itoa(e.Port)))
	if err != nil {
		return nil, nil, fmt.Errorf("listen on executor port %d: %w", e.Port, err)
	}
	e.listener = ln
	return ln, e.httpServer, nil
}

// RunWithRegistry 先绑定端口，再注册节点。注册失败时释放端口。
func (e *Executor) RunWithRegistry(registry Registry) (err error) {
	ln, server, err := e.listen()
	if err != nil {
		return err
	}
	defer func() {
		err = errors.Join(err, e.Close())
	}()
	if registry != nil {
		if err := registry.RegisterExecutor(); err != nil {
			return err
		}
		defer registry.RemoveRegisterExecutor()
	}
	if err := server.Serve(&boundedListener{Listener: ln, slots: make(chan struct{}, 256)}); err != nil && !errors.Is(err, net.ErrClosed) && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("serve executor: %w", err)
	}
	return nil
}

// Close 停止监听并等待在途 HTTP 请求完成。关闭后的执行器不可重新启动。
func (e *Executor) Close() error {
	e.mu.Lock()
	e.closed = true
	ln, server := e.listener, e.httpServer
	e.listener = nil
	e.mu.Unlock()
	if ln == nil {
		return nil
	}
	// 仅关闭 listener 会遗留可继续发送请求的 keep-alive 连接。
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	err := server.Shutdown(ctx)
	if err != nil {
		err = errors.Join(err, server.Close())
	}
	// 注册失败或关闭早于 Serve 时，HTTP 服务尚未接管监听器。
	if closeErr := ln.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
		err = errors.Join(err, closeErr)
	}
	return err
}

// 在 net/http 为连接启动 goroutine 前限制并发，包括尚未发完请求头的连接。
type boundedListener struct {
	net.Listener
	slots chan struct{}
}

func (l *boundedListener) Accept() (net.Conn, error) {
	for {
		c, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		select {
		case l.slots <- struct{}{}:
			return &boundedConn{Conn: c, release: sync.OnceFunc(func() { <-l.slots })}, nil
		default:
			if err := c.Close(); err != nil {
				log.Printf("xxl-job: close excess connection: %v", err)
			}
		}
	}
}

type boundedConn struct {
	net.Conn
	release func()
}

func (c *boundedConn) Close() error {
	defer c.release()
	return c.Conn.Close()
}
