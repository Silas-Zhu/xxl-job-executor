// Package option 提供执行器配置与默认值。
package option

import "time"

const (
	defaultAdminAddr = "http://localhost:8080/xxl-job-admin/"
	defaultAppName   = "go-executor"
	defaultPort      = 8081
	defaultTimeout   = 5 * time.Second
	defaultBeatTime  = 20 * time.Second
)

// Option 修改一项客户端配置。
type Option func(*ClientOptions)

// ClientOptions 保存执行器配置。IsEnable 和 LogLevel 留给调用方使用，SDK 不据此启停服务或过滤日志。
type ClientOptions struct {
	// ListenIP 为空时监听所有网卡。AdvertiseURL 可指定调度中心实际访问的内网地址。
	ListenIP     string `yaml:"listenIP"`
	AdvertiseURL string `yaml:"advertiseURL"`
	// AllowedScripts 为 nil 时支持全部内置脚本。显式传入空切片时只接受 BEAN。
	AllowedScripts []string `yaml:"allowedScripts"`
	// MaxActiveJobs 和 MaxPendingJobs 分别限制活动队列数和全局待执行数，零值不限制。
	MaxActiveJobs  int           `yaml:"maxActiveJobs"`
	MaxPendingJobs int           `yaml:"maxPendingJobs"`
	IsEnable       bool          `yaml:"isEnable"`
	ServerAddrs    []string      `yaml:"serverAddrs"`
	AccessToken    string        `yaml:"accessToken"`
	AppName        string        `yaml:"appName"`
	ClientPort     int           `yaml:"clientPort"`
	Timeout        time.Duration `yaml:"timeout"`
	BeatTime       time.Duration `yaml:"beatTime"`
	LogLevel       int           `yaml:"logLevel"`
}

// NewClientOptions 按传入顺序应用配置，不隐式填充默认值。
func NewClientOptions(opts ...Option) ClientOptions {
	clientOptions := ClientOptions{}
	for _, opt := range opts {
		opt(&clientOptions)
	}
	return clientOptions
}

// WithDefaultOptions 仅填充零值字段，保留已显式设置的选项。
func WithDefaultOptions() Option {
	return (*ClientOptions).ApplyDefaults
}

// ApplyDefaults 只填充未配置的字段。
func (o *ClientOptions) ApplyDefaults() {
	if len(o.ServerAddrs) == 0 {
		o.ServerAddrs = []string{defaultAdminAddr}
	}
	if o.AppName == "" {
		o.AppName = defaultAppName
	}
	if o.ClientPort == 0 {
		o.ClientPort = defaultPort
	}
	if o.Timeout == 0 {
		o.Timeout = defaultTimeout
	}
	if o.BeatTime == 0 {
		o.BeatTime = defaultBeatTime
	}
	if o.LogLevel == 0 {
		o.LogLevel = 1
	}
}

// WithServerAddrs 设置调度中心根地址列表，地址应包含部署路径。
func WithServerAddrs(addrs ...string) Option {
	return func(o *ClientOptions) {
		o.ServerAddrs = addrs
	}
}

// WithAccessToken 设置执行器与调度中心共用的鉴权令牌。
func WithAccessToken(token string) Option {
	return func(o *ClientOptions) {
		o.AccessToken = token
	}
}

// WithAppName 设置已在调度中心建档的执行器组标识。
func WithAppName(name string) Option {
	return func(o *ClientOptions) {
		o.AppName = name
	}
}

// WithClientPort 设置监听和自动注册共用的 TCP 端口。
func WithClientPort(port int) Option {
	return func(o *ClientOptions) {
		o.ClientPort = port
	}
}

// WithTimeout 设置单次请求调度中心的超时时间，不控制任务执行时长。
func WithTimeout(timeout time.Duration) Option {
	return func(o *ClientOptions) {
		o.Timeout = timeout
	}
}

// WithBeatTime 设置自动续约间隔。
func WithBeatTime(beatTime time.Duration) Option {
	return func(o *ClientOptions) {
		o.BeatTime = beatTime
	}
}

// WithLogLevel 为调用方保存日志级别。
func WithLogLevel(level int) Option {
	return func(o *ClientOptions) {
		o.LogLevel = level
	}
}
