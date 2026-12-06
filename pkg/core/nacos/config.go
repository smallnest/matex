// Package nacos adapts a Nacos config center to verticle.ConfigSource.
package nacos

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nacos-group/nacos-sdk-go/v2/clients"
	"github.com/nacos-group/nacos-sdk-go/v2/clients/config_client"
	"github.com/nacos-group/nacos-sdk-go/v2/common/constant"
	"github.com/nacos-group/nacos-sdk-go/v2/vo"

	"github.com/smallnest/matex/pkg/core/config"
	"github.com/smallnest/matex/pkg/core/obs"
	"github.com/smallnest/matex/pkg/core/verticle"
)

// Config configures the `nacos:` section of config.yaml.
type Config struct {
	ServerAddr  string `json:"server_addr" optional:""`
	Namespace   string `json:"namespace" optional:""`
	Group       string `json:"group" default:"DEFAULT_GROUP"`
	DataID      string `json:"data_id" default:"matex.yaml"`
	ServiceData string `json:"service_data_id" optional:""`
	Type        string `json:"type" default:"yaml"`
	Timeout     string `json:"timeout" default:"10s"`
	Username    string `json:"username" env:"NACOS_USERNAME" optional:""`
	Password    string `json:"password" env:"NACOS_PASSWORD" optional:""`
	AccessKey   string `json:"access_key" env:"NACOS_ACCESS_KEY" optional:""`
	SecretKey   string `json:"secret_key" env:"NACOS_SECRET_KEY" optional:""`
	StsToken    string `json:"sts_token" env:"NACOS_STS_TOKEN" optional:""`
	CacheDir    string `json:"cache_dir" optional:""`
	LogDir      string `json:"log_dir" optional:""`
	LogLevel    string `json:"log_level" default:"warn"`
}

// Validate checks Nacos configuration invariants before calling the SDK.
func (c Config) Validate() error {
	if strings.TrimSpace(c.ServerAddr) == "" {
		return errors.New("nacos: server_addr is required")
	}
	if c.Username != "" && c.AccessKey != "" {
		return errors.New("nacos: set username/password or access_key/secret_key, not both")
	}
	if (c.AccessKey == "") != (c.SecretKey == "") {
		return errors.New("nacos: access_key and secret_key must be set together")
	}
	switch c.Type {
	case "yaml", "properties", "text":
	default:
		return fmt.Errorf("nacos: type %q must be yaml, properties or text", c.Type)
	}
	if _, err := time.ParseDuration(c.Timeout); err != nil {
		return fmt.Errorf("nacos: timeout: %w", err)
	}
	return nil
}

func (c Config) readyTimeout() time.Duration {
	d, err := time.ParseDuration(c.Timeout)
	if err != nil || d <= 0 {
		return 10 * time.Second
	}
	return d
}

// Module returns a verticle.ConfigSourceFactory that activates Nacos when `nacos.server_addr` is set.
func Module() verticle.Module { return module{} }

type module struct{}

func (module) Section() string { return "nacos" }

func (module) BuildSource(raw map[string]any, svcName string) (verticle.ConfigSource, error) {
	sec, _ := raw["nacos"].(map[string]any)
	if len(sec) == 0 {
		return nil, nil
	}
	var cfg Config
	if err := config.ParseMap(sec, &cfg); err != nil {
		return nil, err
	}
	if strings.TrimSpace(cfg.ServerAddr) == "" {
		return nil, nil
	}
	return New(cfg, svcName)
}

func (module) Init(context.Context, map[string]any, *verticle.Env) error { return nil }

// Client wraps Nacos IConfigClient and implements verticle.ConfigSource.
type Client struct {
	cfg     Config
	svcName string
	cc      config_client.IConfigClient

	mu        sync.Mutex
	cancel    context.CancelFunc
	closeOnce sync.Once
}

var _ verticle.ConfigSource = (*Client)(nil)

// New creates a Nacos Client for serviceName.
func New(cfg Config, serviceName string) (*Client, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	servers, err := parseServers(cfg.ServerAddr)
	if err != nil {
		return nil, err
	}
	cc, err := clients.NewConfigClient(vo.NacosClientParam{
		ClientConfig:  newClientConfig(cfg, serviceName),
		ServerConfigs: servers,
	})
	if err != nil {
		return nil, fmt.Errorf("nacos: create client: %w", err)
	}
	return &Client{cfg: cfg, svcName: strings.ToLower(serviceName), cc: cc}, nil
}

func newClientConfig(c Config, serviceName string) *constant.ClientConfig {
	svcDir := strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			return r
		}
		return '_'
	}, strings.ToLower(serviceName))
	if svcDir == "" {
		svcDir = "default"
	}
	base := filepath.Join(os.TempDir(), "matex-nacos", svcDir)
	logDir := c.LogDir
	if logDir == "" {
		logDir = filepath.Join(base, "log")
	}
	cacheDir := c.CacheDir
	if cacheDir == "" {
		cacheDir = filepath.Join(base, "cache")
	}

	var ram *constant.RamConfig
	if c.StsToken != "" {
		ram = &constant.RamConfig{SecurityToken: c.StsToken}
	}

	return &constant.ClientConfig{
		NamespaceId: c.Namespace,
		TimeoutMs:   uint64(c.readyTimeout().Milliseconds()),
		Username:    c.Username,
		Password:    c.Password,
		AccessKey:   c.AccessKey,
		SecretKey:   c.SecretKey,
		RamConfig:   ram,
		LogLevel:    c.LogLevel,
		LogDir:      logDir,
		CacheDir:    cacheDir,
		AppName:     serviceName,
	}
}

var schemeRe = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9+.-]*://`)

func parseServers(s string) ([]constant.ServerConfig, error) {
	var out []constant.ServerConfig
	for part := range strings.SplitSeq(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		sc := constant.ServerConfig{Scheme: "http"}
		if scheme := schemeRe.FindString(part); scheme != "" {
			sc.Scheme = strings.TrimSuffix(scheme, "://")
			part = strings.TrimPrefix(part, scheme)
		}
		host, portStr, err := net.SplitHostPort(part)
		if err != nil || host == "" {
			return nil, fmt.Errorf("nacos: server_addr %q: want host:port", part)
		}
		port, err := strconv.ParseUint(portStr, 10, 16)
		if err != nil || port == 0 {
			return nil, fmt.Errorf("nacos: server_addr %q: invalid port", part)
		}
		sc.IpAddr, sc.Port = host, port
		out = append(out, sc)
	}
	if len(out) == 0 {
		return nil, errors.New("nacos: server_addr is empty")
	}
	return out, nil
}

func (c *Client) param(dataID string) vo.ConfigParam {
	return vo.ConfigParam{DataId: dataID, Group: c.cfg.Group, Type: c.cfg.Type}
}

func (c *Client) parseFramework(body []byte, svcName string) (map[string]any, []string, error) {
	if c.cfg.Type == "properties" {
		m, err := config.Extract(string(body), "")
		if err != nil {
			return nil, nil, err
		}
		if svcName != "" {
			delete(m, strings.ToLower(svcName))
		}
		return m, nil, nil
	}
	return config.RemoteYAML(body, svcName, nil)
}

func (c *Client) parseSection(body []byte, svcName string) (map[string]any, error) {
	if strings.TrimSpace(string(body)) == "" {
		return nil, nil
	}
	return config.Extract(string(body), svcName)
}

// Load implements verticle.ConfigSource, fetching initial config bounded by ctx.
func (c *Client) Load(ctx context.Context) (map[string]any, map[string]any, error) {
	type res struct {
		fw, svc map[string]any
		err     error
	}
	ch := make(chan res, 1)
	go func() {
		fw, svc, err := c.fetchAll(ctx)
		ch <- res{fw, svc, err}
	}()
	select {
	case <-ctx.Done():
		return nil, nil, fmt.Errorf("nacos load timed out: %w", ctx.Err())
	case r := <-ch:
		return r.fw, r.svc, r.err
	}
}

func (c *Client) fetchAll(ctx context.Context) (map[string]any, map[string]any, error) {
	body, err := c.cc.GetConfig(c.param(c.cfg.DataID))
	if err != nil {
		return nil, nil, fmt.Errorf("nacos: get %s: %w", c.cfg.DataID, err)
	}
	if strings.TrimSpace(body) == "" {
		return nil, nil, fmt.Errorf("nacos: config %s not found (namespace %q, group %q)", c.cfg.DataID, c.cfg.Namespace, c.cfg.Group)
	}
	fw, unknown, err := c.parseFramework([]byte(body), c.svcName)
	if err != nil {
		return nil, nil, fmt.Errorf("nacos: %s: %w", c.cfg.DataID, err)
	}
	for _, k := range unknown {
		obs.Warn(ctx, "unknown framework config key (nacos)", "key", k, "data_id", c.cfg.DataID)
	}
	var svc map[string]any
	if c.cfg.ServiceData != "" {
		sbody, err := c.cc.GetConfig(c.param(c.cfg.ServiceData))
		if err != nil {
			return nil, nil, fmt.Errorf("nacos: get %s: %w", c.cfg.ServiceData, err)
		}
		if svc, err = c.parseSection([]byte(sbody), c.svcName); err != nil {
			return nil, nil, fmt.Errorf("nacos: %s: %w", c.cfg.ServiceData, err)
		}
	}
	return fw, svc, nil
}

// Watch implements verticle.ConfigSource. It subscribes to remote DataIDs and
// blocks until ctx cancels or Close is called, cleanly cancelling listeners.
func (c *Client) Watch(ctx context.Context, onChange func(fw, svc map[string]any)) error {
	wctx, cancel := context.WithCancel(ctx)
	c.mu.Lock()
	c.cancel = cancel
	c.mu.Unlock()
	defer c.Close()

	fire := make(chan struct{}, 1)
	poke := func() {
		select {
		case fire <- struct{}{}:
		default:
		}
	}

	ids := []string{c.cfg.DataID}
	if c.cfg.ServiceData != "" {
		ids = append(ids, c.cfg.ServiceData)
	}
	var subscribed []vo.ConfigParam
	for _, id := range ids {
		p := c.param(id)
		p.OnChange = func(_, _, _, _ string) { poke() }
		if err := c.cc.ListenConfig(p); err != nil {
			for _, sub := range subscribed {
				_ = c.cc.CancelListenConfig(sub)
			}
			return fmt.Errorf("nacos: listen %s: %w", id, err)
		}
		subscribed = append(subscribed, p)
	}
	defer func() {
		for _, sub := range subscribed {
			_ = c.cc.CancelListenConfig(sub)
		}
	}()

	for {
		select {
		case <-wctx.Done():
			return wctx.Err()
		case <-fire:
			fw, svc, err := c.fetchAll(wctx)
			if err != nil {
				obs.Warn(wctx, "nacos config reload failed; keeping previous config", "err", err)
				continue
			}
			onChange(fw, svc)
		}
	}
}

// Timeout returns the configured boot fetch deadline for verticle.
func (c *Client) Timeout() time.Duration { return c.cfg.readyTimeout() }

// Close cancels the active Watch loop and closes the Nacos SDK client.
func (c *Client) Close() {
	c.mu.Lock()
	cancel := c.cancel
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	c.closeOnce.Do(func() {
		if c.cc != nil {
			c.cc.CloseClient()
		}
	})
}
